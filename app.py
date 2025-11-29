import streamlit as st
import pandas as pd
import asyncio
from backend import update_pipeline, run_strategy_scan, ChartEngine, engine
from vnstock import Screener,Listing
from sqlalchemy import inspect

st.set_page_config(layout="wide", page_title="VNStock Analyst Pro")

# --- HEADER ---
st.title("📈 VNStock Technical Strategy Analyst")
st.markdown("---")

# --- SIDEBAR ---
with st.sidebar:
    st.header("⚙️ Control Panel")
    filter_mode = st.radio("Ticker Source", ["VN30", "HOSE > 3000 Bil Cap", "Custom List"])
    tickers = []
    if filter_mode == "Custom List":
        raw = st.text_area("Enter Tickers (comma separated)", "HPG,SSI,VND,FPT,MWG")
        tickers = [x.strip().upper() for x in raw.split(',') if x.strip()]
    elif filter_mode == "VN30":
        listing = Listing(source='VCI')
        tickers = listing.symbols_by_group('VN30')
    else:
        try:
            folio = Screener().stock(params={"exchangeName": "HOSE"}, limit=1700)
            folio = folio[(folio['market_cap']>3000)]
            tickers = list(folio['ticker'])
            st.success(f"Found {len(tickers)} tickers.")
        except: tickers = ["HPG", "SSI", "VNINDEX"]

    st.divider()
    if st.button("🔄 UPDATE DATA"):
        progress_bar = st.progress(0)
        status_text = st.empty()
        status_text.text("Initializing update pipeline...")
        try:
            if 'win_policy_set' not in st.session_state:
                 import sys
                 if sys.platform == 'win32':
                     asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
                     st.session_state['win_policy_set'] = True
            asyncio.run(update_pipeline(tickers, lambda x: progress_bar.progress(x)))
            progress_bar.progress(1.0)
            status_text.success("✅ Update Complete!")
            st.rerun()
        except Exception as e: st.error(f"Update failed: {e}")

# --- MAIN DASHBOARD ---
st.subheader("📊 Signal Scanner")
inspector = inspect(engine)
if not any(t.endswith('_daily') for t in inspector.get_table_names()):
    st.warning("Database is empty. Please select a ticker source and click 'UPDATE DATA' first.")
else:
    if "results" not in st.session_state: st.session_state.results = {}
    if "selected_ticker" not in st.session_state: st.session_state.selected_ticker = None
    
    if st.button("🚀 SCAN MARKET"):
        with st.spinner("Analyzing market data..."):
            st.session_state.results = run_strategy_scan()
            # Reset selection on new scan
            if not st.session_state.selected_ticker and st.session_state.results:
                 first_key = list(st.session_state.results.keys())[0]
                 if not st.session_state.results[first_key].empty:
                     st.session_state.selected_ticker = st.session_state.results[first_key].iloc[0]['Tickerid']

    results = st.session_state.results
    if not results:
        st.info("No signals found or scan not run yet.")
    else:
        # 1. RESULT LIST AREA
        tabs = st.tabs(list(results.keys()))
        
        selection_changed = False
        
        for i, (name, df) in enumerate(results.items()):
            with tabs[i]:
                st.caption("Select a row below to view chart:")
                # REMOVED YELLOW HIGHLIGHT: Passed raw df instead of df.style.highlight_max
                event = st.dataframe(
                    df, 
                    use_container_width=True,
                    hide_index=True,
                    on_select="rerun",
                    selection_mode="single-row",
                    key=f"df_{i}"
                )
                
                # Handle Selection
                if len(event.selection.rows) > 0:
                    selected_row_idx = event.selection.rows[0]
                    ticker_from_row = df.iloc[selected_row_idx]['Tickerid']
                    if st.session_state.selected_ticker != ticker_from_row:
                        st.session_state.selected_ticker = ticker_from_row
                        selection_changed = True
        
        if selection_changed:
            st.rerun()

        st.markdown("---")

        # 2. CHART AREA
        st.header("📉 Technical Chart Analysis")
        
        col_input, col_chart = st.columns([1, 3])
        
        with col_input:
            current_val = st.session_state.selected_ticker if st.session_state.selected_ticker else ""
            
            def update_ticker_from_input():
                st.session_state.selected_ticker = st.session_state.ticker_input_box.upper()

            ticker_input = st.text_input(
                "Ticker ID:", 
                value=current_val, 
                key="ticker_input_box",
                on_change=update_ticker_from_input
            )
            if ticker_input: st.info(f"Viewing: **{ticker_input}**")

        with col_chart:
            target_ticker = st.session_state.selected_ticker
            if target_ticker:
                with st.spinner(f"Generating chart for {target_ticker}..."):
                    chart_buf = ChartEngine.generate_chart(target_ticker)
                    if chart_buf:
                        st.image(chart_buf, caption=f'{target_ticker} Analysis', use_column_width=True)
                    else:
                        st.warning(f"No chart data found for {target_ticker}.")