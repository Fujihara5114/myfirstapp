from sqlalchemy import create_engine, text
from sqlalchemy.pool import QueuePool
import os

# --- CLOUD DATABASE CONFIG ---
# Replace with your actual Supabase Connection String
# Example: "postgresql://postgres:password123@db.supabase.co:5432/postgres"
DB_URI = os.getenv("postgresql://postgres:Lightsphere@5114@db.vdblqwmzdkclocxqefme.supabase.co:5432/postgres", "sqlite:///chungkhoan_pro.db")

def get_engine():
    """
    Returns the SQLAlchemy engine.
    Automatically detects if we are using SQLite (local) or PostgreSQL (cloud).
    """
    is_sqlite = DB_URI.startswith("sqlite")
    
    connect_args = {'check_same_thread': False} if is_sqlite else {}
    
    engine = create_engine(
        DB_URI, 
        poolclass=QueuePool,
        pool_size=20,
        max_overflow=30,
        pool_pre_ping=True,  # Critical for cloud DBs to handle disconnects
        connect_args=connect_args
    )
    return engine

def init_db():
    """Initializes DB."""
    engine = get_engine()
    
    # SQLite optimizations (only apply if running locally)
    if DB_URI.startswith("sqlite"):
        with engine.connect() as conn:
            conn.execute(text("PRAGMA journal_mode=WAL;"))
            conn.execute(text("PRAGMA synchronous=NORMAL;"))
            
    return engine

# Initialize engine globally
engine = init_db()