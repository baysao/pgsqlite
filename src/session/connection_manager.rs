use std::collections::HashMap;
use std::sync::Arc;
use parking_lot::{RwLock, Mutex};
use rusqlite::{Connection, OpenFlags};
use uuid::Uuid;
use crate::config::Config;
use crate::PgSqliteError;
use crate::session::ThreadLocalConnectionCache;
use tracing::{warn, debug, info};

/// Runs a SQLite call that may block (a busy wait on another connection's write lock) without
/// stalling the tokio worker: on the multi-thread runtime the worker's queued tasks move to
/// another thread first. A blocked worker otherwise held the very session that owned the lock
/// (its task sat in that worker's LIFO slot), so the wait ran to the busy timeout.
fn blocking<R>(f: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => tokio::task::block_in_place(f),
        _ => f(),
    }
}

/// Manages per-session SQLite connections for true isolation
pub struct ConnectionManager {
    /// Map of session_id to SQLite connection (each wrapped in its own Mutex for thread safety)
    connections: Arc<RwLock<HashMap<Uuid, Arc<Mutex<Connection>>>>>,
    /// Database path
    db_path: String,
    /// Configuration
    config: Arc<Config>,
}

impl ConnectionManager {
    pub fn new(db_path: String, config: Arc<Config>) -> Self {
        Self {
            connections: Arc::new(RwLock::new(HashMap::new())),
            db_path,
            config,
        }
    }
    
    /// Create a new connection for a session
    pub fn create_connection(&self, session_id: Uuid) -> Result<(), PgSqliteError> {
        let mut connections = self.connections.write();
        
        // Check connection limit
        if connections.len() >= self.config.max_connections {
            return Err(PgSqliteError::Protocol(
                format!("Maximum connection limit ({}) reached", self.config.max_connections)
            ));
        }
        
        // Check if connection already exists
        if connections.contains_key(&session_id) {
            warn!("Connection already exists for session {}", session_id);
            return Ok(());
        }
        
        // Create new connection
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE 
            | OpenFlags::SQLITE_OPEN_CREATE 
            | OpenFlags::SQLITE_OPEN_FULL_MUTEX
            | OpenFlags::SQLITE_OPEN_URI;
        
        debug!("Creating connection for session {} with path: {}", session_id, self.db_path);
            
        let conn = Connection::open_with_flags(&self.db_path, flags)
            .map_err(PgSqliteError::Sqlite)?;
        
        // Set pragmas
        let pragma_sql = format!(
            "PRAGMA journal_mode = {};
             PRAGMA synchronous = {};
             PRAGMA cache_size = {};
             PRAGMA temp_store = MEMORY;
             PRAGMA mmap_size = {};",
            self.config.pragma_journal_mode,
            self.config.pragma_synchronous,
            self.config.pragma_cache_size,
            self.config.pragma_mmap_size
        );
        conn.execute_batch(&pragma_sql)
            .map_err(PgSqliteError::Sqlite)?;
        // Wait for another connection's write lock instead of failing with "database is locked".
        conn.busy_timeout(std::time::Duration::from_millis(self.config.busy_timeout_ms))
            .map_err(PgSqliteError::Sqlite)?;

        // pragma_table_info() is a virtual table; views (e.g. pg_class.relnatts) that call it
        // require trusted_schema=ON. It defaults to ON in the C API, but pin it explicitly
        // so a future default change or defensive-mode setting can't silently break those views.
        conn.execute_batch("PRAGMA trusted_schema=ON;")
            .map_err(PgSqliteError::Sqlite)?;

        // Register functions
        crate::functions::register_all_functions(&conn)
            .map_err(PgSqliteError::Sqlite)?;
        
        // Initialize metadata
        crate::metadata::TypeMetadata::init(&conn)
            .map_err(PgSqliteError::Sqlite)?;
        
        let conn_arc = Arc::new(Mutex::new(conn));
        connections.insert(session_id, conn_arc.clone());
        
        // Cache in thread-local storage for fast access
        ThreadLocalConnectionCache::insert(session_id, conn_arc);
        
        info!("Created new connection for session {} (total connections: {})", session_id, connections.len());
        
        Ok(())
    }
    
    /// Execute a query on a session's connection
    pub fn execute_with_session<F, R>(
        &self, 
        session_id: &Uuid, 
        f: F
    ) -> Result<R, PgSqliteError>
    where
        F: FnOnce(&Connection) -> Result<R, rusqlite::Error>
    {
        // First try thread-local cache (fast path)
        if let Some(conn_arc) = ThreadLocalConnectionCache::get(session_id) {
            return blocking(|| f(&conn_arc.lock()).map_err(PgSqliteError::Sqlite));
        }
        
        // Fall back to global map (slow path)
        let connections = self.connections.read();
        
        // Get the connection Arc
        let conn_arc = connections.get(session_id)
            .ok_or_else(|| PgSqliteError::Protocol(
                format!("No connection found for session {session_id}")
            ))?;
        
        // Clone the Arc to avoid holding the read lock while executing
        let conn_arc = conn_arc.clone();
        
        // Drop the read lock early
        drop(connections);
        
        // Cache in thread-local storage for next time
        ThreadLocalConnectionCache::insert(*session_id, conn_arc.clone());
        
        // Now lock the individual connection
        blocking(|| f(&conn_arc.lock()).map_err(PgSqliteError::Sqlite))
    }
    
    /// Execute a query with a cached connection Arc (avoids HashMap lookup)
    pub fn execute_with_cached_connection<F, R>(
        &self,
        conn_arc: &Arc<Mutex<Connection>>,
        f: F
    ) -> Result<R, PgSqliteError>
    where
        F: FnOnce(&Connection) -> Result<R, rusqlite::Error>
    {
        blocking(|| f(&conn_arc.lock()).map_err(PgSqliteError::Sqlite))
    }
    
    /// Remove a connection when session ends
    pub fn remove_connection(&self, session_id: &Uuid) {
        // Remove from thread-local cache first
        ThreadLocalConnectionCache::remove(session_id);
        
        let mut connections = self.connections.write();
        if connections.remove(session_id).is_some() {
            info!("Removed connection for session {} (remaining connections: {})", session_id, connections.len());
        }
    }
    
    /// Get the number of active connections
    pub fn active_connections(&self) -> usize {
        self.connections.read().len()
    }
    
    /// Check if a session has a connection
    pub fn has_connection(&self, session_id: &Uuid) -> bool {
        self.connections.read().contains_key(session_id)
    }
    
    /// The SQL a client BEGIN runs (`--begin-mode`).
    pub fn begin_sql(&self) -> &'static str {
        if self.config.begin_mode.eq_ignore_ascii_case("DEFERRED") { "BEGIN DEFERRED" } else { "BEGIN IMMEDIATE" }
    }

    /// Force WAL checkpoint on all connections except the specified one
    /// This ensures all connections see committed data from other connections
    pub fn refresh_all_other_connections(&self, excluding_session: &Uuid) -> Result<(), PgSqliteError> {
        // Only do this in WAL mode
        if self.config.pragma_journal_mode != "WAL" {
            return Ok(());
        }
        
        // Copy the list and drop the map lock before touching any connection: holding it while
        // waiting on a busy connection's mutex stalled every session that needed the map (a
        // queued create_connection writer blocks new readers).
        let others: Vec<(Uuid, Arc<Mutex<Connection>>)> = {
            let connections = self.connections.read();
            connections
                .iter()
                .filter(|(id, _)| *id != excluding_session)
                .map(|(id, c)| (*id, c.clone()))
                .collect()
        };
        let mut refresh_count = 0;
        let mut error_count = 0;
        
        for (session_id, conn_arc) in others.iter() {
            // A connection in use (mid-statement, or waiting on the write lock) is skipped, never
            // waited on: it takes a fresh WAL snapshot when its next transaction starts anyway.
            let Some(conn) = conn_arc.try_lock() else {
                debug!("Skipped WAL refresh for busy session {}", session_id);
                continue;
            };
            
            // Force this connection to end its current read transaction and start a new one
            // This is necessary in WAL mode for the connection to see committed changes
            // from other connections
            
            // First, try to end any active read transaction by executing a dummy query
            // and ensuring it's fully consumed
            let _ = conn.query_row("SELECT 1", [], |_row| Ok(()));
            
            // Then force a new transaction context by doing a no-op write transaction
            // This ensures the connection releases its old snapshot and gets a new one
            // Never wait here: a connection another session is writing through is skipped, not
            // waited on (the busy timeout is for client statements), then the timeout is restored.
            let _ = conn.busy_timeout(std::time::Duration::ZERO);
            let refreshed = conn.execute_batch("BEGIN IMMEDIATE; ROLLBACK;");
            let _ = conn.busy_timeout(std::time::Duration::from_millis(self.config.busy_timeout_ms));
            match refreshed {
                Ok(_) => {
                    // Now do the WAL checkpoint with TRUNCATE mode to force WAL to be fully applied
                    // and reset the WAL file, ensuring all connections see the latest data
                    match conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(())) {
                        Ok(_) => {
                            refresh_count += 1;
                            debug!("Refreshed WAL and transaction context for session {}", session_id);
                        }
                        Err(e) => {
                            error_count += 1;
                            debug!("Failed to checkpoint WAL for session {}: {}", session_id, e);
                        }
                    }
                }
                Err(e) => {
                    error_count += 1;
                    debug!("Failed to refresh transaction context for session {}: {}", session_id, e);
                }
            }
        }
        
        debug!("WAL refresh completed: {} success, {} errors, excluding session {}", 
               refresh_count, error_count, excluding_session);
        
        Ok(())
    }
    
    /// Execute a function with a mutable connection for a session
    pub fn execute_with_session_mut<F, R>(
        &self, 
        session_id: &Uuid, 
        f: F
    ) -> Result<R, PgSqliteError>
    where
        F: FnOnce(&mut Connection) -> Result<R, rusqlite::Error>
    {
        // First try thread-local cache (fast path)
        if let Some(conn_arc) = ThreadLocalConnectionCache::get(session_id) {
            return blocking(|| f(&mut conn_arc.lock()).map_err(PgSqliteError::Sqlite));
        }
        
        // Fall back to global map (slow path)
        let connections = self.connections.read();
        
        // Get the connection Arc
        let conn_arc = connections.get(session_id)
            .ok_or_else(|| PgSqliteError::Protocol(format!("No connection found for session {session_id}")))?;
        
        // Clone the Arc to avoid holding the read lock
        let conn_arc = conn_arc.clone();
        
        // Drop the read lock early
        drop(connections);
        
        // Cache in thread-local storage for next time
        ThreadLocalConnectionCache::insert(*session_id, conn_arc.clone());
        
        // Now lock the individual connection for mutable access
        blocking(|| f(&mut conn_arc.lock()).map_err(PgSqliteError::Sqlite))
    }
    
    /// Get the connection Arc for a session (for caching)
    pub fn get_connection_arc(&self, session_id: &Uuid) -> Option<Arc<Mutex<Connection>>> {
        // First try thread-local cache
        if let Some(conn_arc) = ThreadLocalConnectionCache::get(session_id) {
            return Some(conn_arc);
        }
        
        // Fall back to global map
        let conn_arc = self.connections.read().get(session_id).cloned();
        
        // Cache it if found
        if let Some(ref arc) = conn_arc {
            ThreadLocalConnectionCache::insert(*session_id, arc.clone());
        }
        
        conn_arc
    }
    
    /// Execute a function with a mutable cached connection
    pub fn execute_with_cached_connection_mut<F, R>(
        &self,
        conn_arc: &Arc<Mutex<Connection>>,
        f: F
    ) -> Result<R, PgSqliteError>
    where
        F: FnOnce(&mut Connection) -> Result<R, rusqlite::Error>
    {
        blocking(|| f(&mut conn_arc.lock()).map_err(PgSqliteError::Sqlite))
    }
}