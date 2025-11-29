import pandas as pd
import numpy as np
import mplfinance as mpf
import io
import asyncio
import TA  # Your Technical Analysis file
from datetime import datetime, timedelta, date
from vnstock_data import Quote
from sqlalchemy import text, inspect
from database import engine, init_db
import time
import random
from telegram_bot import notifier

# --- CONFIGURATION ---
SEMAPHORE = asyncio.Semaphore(5) 
CONTEXT_PERIOD = 60
UPDATE_INTERVAL_SECONDS = 300 

# --- HELPER FUNCTIONS ---
def safe_round(val, decimals=5):
    try:
        if val is None or pd.isna(val) or val == np.nan: return 0.0
        return round(float(val), decimals)
    except: return 0.0

def apply_ta(df, ticker):
    if df.empty: return df
    
    df.columns = df.columns.str.lower()
    df['time'] = pd.to_datetime(df['time'])
    df = df.sort_values('time').reset_index(drop=True)
    df['quarter'] = df['time'].dt.quarter 
    df['tickerid'] = ticker
    
    cols = ['open', 'high', 'low', 'close', 'volume']
    for c in cols: df[c] = pd.to_numeric(df[c], errors='coerce')
    
    # Indicators
    df['rsi'] = TA.rsi(df['close'], 14)
    df['sma_vol'] = TA.sma(df['volume'], 5)
    
    # DSP & Bands
    df['dsp'] = TA.dynamic_sp(df['close'], 53, 14)
    df['mid'] = round(df['close'] - df['dsp'], 2) 
    
    df['dsp_upper'] = TA.dynamic_sp(df['close'], 70, 14)
    df['upper'] = round(df['close'] - df['dsp_upper'], 2)
    
    df['dsp_lower1'] = TA.dynamic_sp(df['close'], 35, 14)
    df['lower1'] = round(df['close'] - df['dsp_lower1'], 2)
    df['dsp_lower2'] = TA.dynamic_sp(df['close'], 30, 14)
    df['lower2'] = round(df['close'] - df['dsp_lower2'], 2)
    df['dsp_lower3'] = TA.dynamic_sp(df['close'], 25, 14)
    df['lower3'] = round(df['close'] - df['dsp_lower3'], 2)

    # TSI
    close_list = df['close'].tolist()
    try:
        df['TSI_F_S'] = TA.tsi_f(close_list, 5) 
        df['TSI_F_L'] = TA.tsi_f(close_list, 14)
    except:
        df['TSI_F_S'] = np.nan
        df['TSI_F_L'] = np.nan
        
    return df

def _sync_fetch_data_robust(ticker, fetch_start, interval='1D', retries=3):
    tmr = datetime.now() + timedelta(days=1)
    delay = 1.5 
    for attempt in range(retries):
        try:
            time.sleep(delay + random.uniform(0.1, 0.5)) 
            df = Quote(source='VCI', symbol=ticker).history(start=fetch_start, end=str(tmr.date()), interval=interval)
            if df is not None and not df.empty: return df
            return pd.DataFrame()
        except Exception as e:
            if "429" in str(e) or "Rate limit" in str(e):
                delay *= 2; time.sleep(delay)
            else: delay += 1
    return pd.DataFrame()

async def process_ticker_base(ticker, resolution):
    res_map = {'daily': '1D', 'weekly': '1W', 'monthly': '1M'}
    api_interval = res_map.get(resolution)
    table_name = f"{ticker}_{resolution}"
    inspector = inspect(engine)
    last_date = None
    
    if inspector.has_table(table_name):
        with engine.connect() as conn:
            try:
                res = conn.execute(text(f"SELECT MAX(time) FROM {table_name}")).scalar()
                if res: last_date = datetime.strptime(res.split()[0], '%Y-%m-%d').date()
            except: pass
    
    if last_date:
        if resolution == 'daily' and last_date == date.today(): return True
        start_date = last_date.strftime('%Y-%m-%d') 
    else:
        start_date = '2000-01-01'

    async with SEMAPHORE:
        loop = asyncio.get_running_loop()
        df = await loop.run_in_executor(None, _sync_fetch_data_robust, ticker, start_date, api_interval)
    
    if df is None or df.empty: return False
    
    try:
        if last_date:
            with engine.connect() as conn:
                old_df = pd.read_sql(text(f"SELECT * FROM {table_name} ORDER BY time DESC LIMIT {CONTEXT_PERIOD}"), conn)
            old_df['time'] = pd.to_datetime(old_df['time'])
            df['time'] = pd.to_datetime(df['time'])
            combined = pd.concat([old_df, df], ignore_index=True).drop_duplicates('time').sort_values('time')
            processed = apply_ta(combined, ticker)
            to_save = processed[processed['time'].dt.date >= last_date].copy()
        else:
            to_save = apply_ta(df, ticker)
            
        if not to_save.empty:
            to_save['time'] = to_save['time'].dt.strftime('%Y-%m-%d')
            if resolution in ['weekly', 'monthly'] and last_date:
                 with engine.connect() as conn:
                     conn.execute(text(f"DELETE FROM {table_name} WHERE time >= '{start_date}'"))
                     conn.commit()
            to_save.to_sql(table_name, con=engine, if_exists='append', index=False)
    except Exception as e:
        print(f"Error processing {ticker} {resolution}: {e}")
        return False
    return True

def process_derived_timeframes(ticker):
    try:
        with engine.connect() as conn:
            weekly = pd.read_sql(text(f"SELECT * FROM {ticker}_weekly"), conn, parse_dates=['time'])
        if not weekly.empty:
            weekly.set_index('time', inplace=True)
            agg_rules = {'open':'first', 'high':'max', 'low':'min', 'close':'last', 'volume':'sum'}
            biweekly = weekly.resample('2W', label='left', closed='left').agg(agg_rules).dropna()
            if not biweekly.empty:
                w2_proc = apply_ta(biweekly.reset_index(), ticker)
                w2_proc['time'] = w2_proc['time'].dt.strftime('%Y-%m-%d')
                w2_proc.to_sql(f"{ticker}_biweekly", con=engine, if_exists='replace', index=False)

        with engine.connect() as conn:
            monthly = pd.read_sql(text(f"SELECT * FROM {ticker}_monthly"), conn, parse_dates=['time'])
        if not monthly.empty:
            monthly.set_index('time', inplace=True)
            agg_rules = {'open':'first', 'high':'max', 'low':'min', 'close':'last', 'volume':'sum'}
            quarterly = monthly.resample('QS', label='left', closed='left').agg(agg_rules).dropna()
            if not quarterly.empty:
                q_proc = apply_ta(quarterly.reset_index(), ticker)
                q_proc['time'] = q_proc['time'].dt.strftime('%Y-%m-%d')
                q_proc.to_sql(f"{ticker}_quarterly", con=engine, if_exists='replace', index=False)
    except: pass

async def update_pipeline(tickers, progress_callback):
    total = len(tickers)
    for i, t in enumerate(tickers):
        await process_ticker_base(t, 'daily')
        await asyncio.sleep(0.5) 
        await process_ticker_base(t, 'weekly')
        await asyncio.sleep(0.5)
        await process_ticker_base(t, 'monthly')
        process_derived_timeframes(t)
        if progress_callback: progress_callback((i + 1) / total)
        await asyncio.sleep(1.0) 

async def run_auto_update_loop(tickers):
    print("--- Auto-Update Service Started ---")
    while True:
        try:
            await update_pipeline(tickers, None)
            results = run_strategy_scan() 
            if results:
                for name, df in results.items():
                    if not df.empty:
                        msg = f"**{name}**\n```\n{df[['Tickerid', 'Close', 'Delta']].to_string(index=False, header=True)}\n```"
                        if len(msg) > 4000: msg = msg[:4000] + "\n..."
                        notifier.send_message(msg)
                        top_ticker = df.iloc[0]['Tickerid']
                        chart_buf = ChartEngine.generate_chart(top_ticker)
                        if chart_buf: notifier.send_chart(chart_buf, caption=f"Top Signal: {top_ticker} ({name})")
        except Exception as e: print(f"Auto-Update Error: {e}")
        await asyncio.sleep(UPDATE_INTERVAL_SECONDS)

# --- CHARTING ENGINE ---
class ChartEngine:
    @staticmethod
    def get_data(ticker, tf_code, limit=350):
        tf_map = {'D': 'daily', 'W': 'weekly', 'M': 'monthly', 'Q': 'quarterly', 'W2': 'biweekly'}
        table = f"{ticker}_{tf_map.get(tf_code)}"
        try:
            with engine.connect() as conn:
                if not inspect(engine).has_table(table): return None
                q = text(f"SELECT * FROM {table} ORDER BY time DESC LIMIT {limit}")
                df = pd.read_sql(q, conn)
            if df.empty: return None
            df['time'] = pd.to_datetime(df['time'])
            df['year'] = df['time'].dt.year
            df['week'] = df['time'].dt.isocalendar().week
            df['month'] = df['time'].dt.month
            df['quarter'] = df['time'].dt.quarter
            df['week2'] = df['week'].apply(lambda x: x + 1 if x % 2 != 0 else x) 
            return df.sort_values('time')
        except: return None

    @staticmethod
    def generate_chart(ticker, period=270):
        tf = ChartEngine.get_data(ticker, 'D', period + 200)
        w = ChartEngine.get_data(ticker, 'W', period + 50)
        m = ChartEngine.get_data(ticker, 'M', period + 50)
        q = ChartEngine.get_data(ticker, 'Q', period + 50)
        w2 = ChartEngine.get_data(ticker, 'W2', period + 50)
        
        if tf is None or tf.empty: return None
        if w is None: w = pd.DataFrame(columns=tf.columns)
        if m is None: m = pd.DataFrame(columns=tf.columns)
        if q is None: q = pd.DataFrame(columns=tf.columns)
        if w2 is None: w2 = pd.DataFrame(columns=tf.columns)

        w_indicator = pd.merge(tf, w, how='left', on=['week','year'], suffixes=('', '_y')).fillna(0)
        w2_indicator = pd.merge(tf, w2, how='left', on=['week2','year'], suffixes=('', '_y')).fillna(0)
        m_indicator = pd.merge(tf, m, how='left', on=['month','year'], suffixes=('', '_y')).fillna(0)
        q_indicator = pd.merge(tf, q, how='left', on=['quarter','year'], suffixes=('', '_y')).fillna(0)

        chart = tf.tail(period).set_index('time')
        slice_len = min(len(chart), len(w_indicator), len(w2_indicator), len(m_indicator), len(q_indicator))
        
        # Slicing
        w_indicator = w_indicator.iloc[-slice_len:]
        w2_indicator = w2_indicator.iloc[-slice_len:]
        m_indicator = m_indicator.iloc[-slice_len:]
        q_indicator = q_indicator.iloc[-slice_len:]
        tf_slice = tf.iloc[-slice_len:]
        chart = chart.iloc[-slice_len:]

        # Series
        def safe_series(df, col): return df[col] if col in df.columns else pd.Series(0, index=df.index)
        
        # Scalars
        def get_scalar(df_row, col):
            val = df_row.get(col)
            if isinstance(val, pd.Series): val = val.iloc[0]
            return safe_round(val)

        short = get_scalar(tf_slice.iloc[-1], 'TSI_F_S')
        long = get_scalar(tf_slice.iloc[-1], 'TSI_F_L')
        w_short = get_scalar(w.iloc[-1], 'TSI_F_S') if not w.empty else 0
        w_long = get_scalar(w.iloc[-1], 'TSI_F_L') if not w.empty else 0
        w2_short = get_scalar(w2.iloc[-1], 'TSI_F_S') if not w2.empty else 0
        m_short = get_scalar(m.iloc[-1], 'TSI_F_S') if not m.empty else 0

        rsi_tf = get_scalar(tf_slice.iloc[-1], 'rsi')
        rsi_w = get_scalar(w.iloc[-1], 'rsi') if not w.empty else 0
        rsi_m = get_scalar(m.iloc[-1], 'rsi') if not m.empty else 0
        rsi_q = get_scalar(q.iloc[-1], 'rsi') if not q.empty else 0
        
        trend = 'No trend'
        if rsi_m > 53 and rsi_q > 53: trend = 'Uptrend'
        elif rsi_tf < 53 and rsi_m > 53 and rsi_q > 53: trend = 'Uptrend correction'
        elif rsi_m < 53: trend = 'Downtrend'

        # Annotations text
        def txt(s): return str(safe_round(s.iloc[-1] if not s.empty else 0))
        
        w_m_txt = txt(safe_series(w_indicator, 'mid_y'))
        m_m_txt = txt(safe_series(m_indicator, 'mid_y'))
        q_m_txt = txt(safe_series(q_indicator, 'mid_y'))
        tf_m_txt = txt(safe_series(tf_slice, 'mid'))

        apds = [
            mpf.make_addplot(safe_series(tf_slice, 'lower1'), color='gray', width=0.5),
            mpf.make_addplot(safe_series(tf_slice, 'lower2'), color='gray', width=0.5),
            mpf.make_addplot(safe_series(tf_slice, 'lower3'), color='gray', width=0.5),
            mpf.make_addplot(safe_series(w_indicator, 'upper_y'), color='red', width=1.0),
            mpf.make_addplot(safe_series(tf_slice, 'mid'), color='blue', width=1.0),
            mpf.make_addplot(safe_series(w_indicator, 'mid_y'), color='pink', linestyle='-.', width=1.0),
            mpf.make_addplot(safe_series(m_indicator, 'mid_y'), color='orange', linestyle='-.', width=1.0),
            mpf.make_addplot(safe_series(q_indicator, 'mid_y'), color='red', linestyle='-.', width=1.0),
            
            mpf.make_addplot(safe_series(tf_slice, 'TSI_F_S'), color='red', panel=2, width=1.2),
            mpf.make_addplot(safe_series(tf_slice, 'TSI_F_L'), color='green', panel=2, width=1.2),
            mpf.make_addplot(safe_series(w_indicator, 'TSI_F_S_y'), color='orange', panel=2, width=1.0),
            mpf.make_addplot(safe_series(w_indicator, 'TSI_F_L_y'), color='blue', panel=2, width=1.0),
            mpf.make_addplot(safe_series(w2_indicator, 'TSI_F_S_y'), color='cyan', panel=2, width=1.0),
            mpf.make_addplot(safe_series(m_indicator, 'TSI_F_S_y'), color='yellow', panel=2, width=1.0),
            
            mpf.make_addplot(safe_series(tf_slice, 'rsi'), color='green', panel=3, width=1.2),
            mpf.make_addplot(safe_series(w_indicator, 'rsi_y'), color='blue', panel=3, width=1.0),
            mpf.make_addplot(safe_series(m_indicator, 'rsi_y'), color='orange', panel=3, width=1.0),
            mpf.make_addplot(safe_series(q_indicator, 'rsi_y'), color='red', panel=3, width=1.0)
        ]

        buf = io.BytesIO()
        style = mpf.make_mpf_style(base_mpf_style='yahoo', rc={'font.size': 8, 'figure.facecolor': 'white'})
        
        try:
            fig, axes = mpf.plot(chart, figscale=2, type='candle', volume=True, style=style, 
                                 returnfig=True, addplot=apds, 
                                 panel_ratios=(4,1,2,2), tight_layout=True)
            
            axes[0].set_ylabel("Price")
            axes[2].set_ylabel("Volume")
            axes[4].set_ylabel("TSI")
            axes[6].set_ylabel("RSI")

            # Clean Aligned Annotations using Axes Coordinates (0-1 range)
            # Left Panel: Matrix Data
            axes[4].text(0.02, 0.9, f"D: {short}", transform=axes[4].transAxes, color='red', fontsize=9, fontweight='bold')
            axes[4].text(0.02, 0.75, f"D_L: {long}", transform=axes[4].transAxes, color='green', fontsize=9)
            axes[4].text(0.02, 0.6, f"W: {w_short}", transform=axes[4].transAxes, color='orange', fontsize=9)
            axes[4].text(0.02, 0.45, f"W_L: {w_long}", transform=axes[4].transAxes, color='blue', fontsize=9)
            axes[4].text(0.02, 0.3, f"W2: {w2_short}", transform=axes[4].transAxes, color='cyan', fontsize=9)
            axes[4].text(0.02, 0.15, f"M: {m_short}", transform=axes[4].transAxes, color='gold', fontsize=9)

            axes[6].text(0.02, 0.9, f"D: {rsi_tf}", transform=axes[6].transAxes, color='green', fontsize=9)
            axes[6].text(0.02, 0.75, f"W: {rsi_w}", transform=axes[6].transAxes, color='blue', fontsize=9)
            axes[6].text(0.02, 0.6, f"M: {rsi_m}", transform=axes[6].transAxes, color='orange', fontsize=9)
            axes[6].text(0.02, 0.45, f"Q: {rsi_q}", transform=axes[6].transAxes, color='red', fontsize=9)
            axes[6].text(0.02, 0.2, f"TREND: {trend}", transform=axes[6].transAxes, color='black', fontsize=10, fontweight='bold')

            # Right Side: Price Levels (Aligned to right edge)
            axes[0].text(0.98, 0.95, f"Daily SP: {tf_m_txt}", transform=axes[0].transAxes, color='blue', ha='right', fontsize=9)
            axes[0].text(0.98, 0.90, f"Week SP: {w_m_txt}", transform=axes[0].transAxes, color='hotpink', ha='right', fontsize=9)
            axes[0].text(0.98, 0.85, f"Month SP: {m_m_txt}", transform=axes[0].transAxes, color='orange', ha='right', fontsize=9)
            axes[0].text(0.98, 0.80, f"Quarter SP: {q_m_txt}", transform=axes[0].transAxes, color='red', ha='right', fontsize=9)

            fig.savefig(buf, format='png', dpi=150, bbox_inches='tight')
            buf.seek(0)
            return buf
        except Exception as e:
            print(f"MPF Error {ticker}: {e}")
            return None

# --- SCANNER ---
def fetch_market_state(tickers):
    tfs = {'D1':'daily','W1':'weekly','W2A':'biweekly','M1':'monthly','Q1':'quarterly'}
    master_data = []
    with engine.connect() as conn:
        for t in tickers:
            rec = {'tickerid':t}; valid=True
            for prefix, suffix in tfs.items():
                try:
                    q = text(f"SELECT * FROM {t}_{suffix} ORDER BY time DESC LIMIT 2")
                    df = pd.read_sql(q, conn)
                    if df.empty: valid=False; break
                    cur = df.iloc[0]
                    rec[f'{prefix}_RSI'] = cur.get('rsi',0)
                    rec[f'{prefix}_TSI_F_S'] = cur.get('TSI_F_S',0)
                    rec[f'{prefix}_TSI_F_L'] = cur.get('TSI_F_L',0)
                    rec[f'{prefix}_MID'] = cur.get('mid',0)
                    rec[f'{prefix}_DSP'] = cur.get('dsp',0)
                    if prefix == 'D1':
                        rec['close'] = cur.get('close',0)
                        rec['sma_vol'] = cur.get('sma_vol',0)
                        rec['Date'] = cur.get('time','')
                    if len(df)>1:
                        prev = df.iloc[1]
                        rec[f'{prefix}1_RSI'] = prev.get('rsi',0)
                        rec[f'{prefix}1_TSI_F_S'] = prev.get('TSI_F_S',0)
                        rec[f'{prefix}1_TSI_F_L'] = prev.get('TSI_F_L',0)
                    else:
                        rec[f'{prefix}1_RSI'] = 0
                        rec[f'{prefix}1_TSI_F_S'] = 0
                        rec[f'{prefix}1_TSI_F_L'] = 0
                except: valid=False; break
            if valid: master_data.append(rec)
    return pd.DataFrame(master_data)

def run_strategy_scan():
    inspector = inspect(engine)
    tables = inspector.get_table_names()
    tickers = sorted(list(set([t.split('_')[0] for t in tables if t.endswith('_daily')])))
    if not tickers: return {}
    df = fetch_market_state(tickers)
    if df.empty: return {}
    for c in [c for c in df.columns if c not in ['tickerid','Date']]:
        df[c] = pd.to_numeric(df[c], errors='coerce').fillna(0)
    vol = df['sma_vol'] > 300000
    
    masks = {
        'Step in Wave 1': ((df['D1_RSI']>53)&(df['D11_RSI']<53)&(df['W1_RSI']>=53)&(df['M1_RSI']>=53)&(df['Q1_RSI']>53)&(df['M1_RSI']<58)&vol),
        'Wave 1': ((df['D1_RSI']>53)&(df['W1_RSI']>53)&(df['M1_RSI']>=53)&(df['Q1_RSI']>53)&(df['M1_RSI']<58)&vol),
        'Wave 3': ((df['W1_RSI']>58)&(df['M1_RSI']>58)&(df['Q1_RSI']<70)&(df['Q1_RSI']>53)&vol),
        'Wave 5': ((df['W1_RSI']>70)&(df['M1_RSI']>70)&(df['Q1_RSI']>70)&vol),
        'Buy Point 10%': ((df['D1_RSI']>53)&(df['D11_RSI']<53)&(df['D1_TSI_F_S']<0.85)&(df['D11_TSI_F_S']<df['D1_TSI_F_S'])&vol),
        'Buy Point 30%': ((df['D1_RSI']>53)&(df['W1_RSI']>53)&(df['W11_RSI']<53)&(df['D1_TSI_F_S']<0.85)&(df['W11_TSI_F_S']<df['W1_TSI_F_S'])&vol),
        'Buy Point 50%': ((df['D1_RSI']>53)&(df['D11_RSI']<53)&(df['M1_RSI']>53)&(df['M11_RSI']<53)&(df['D1_TSI_F_S']<0.85)&(df['M11_TSI_F_S']<df['M1_TSI_F_S'])&vol),
        'Buy Point 100%': ((df['D1_RSI']>53)&(df['D11_RSI']<53)&(df['Q1_RSI']>53)&(df['Q11_RSI']<53)&(df['D1_TSI_F_S']<0.85)&(df['Q11_TSI_F_S']<df['Q1_TSI_F_S'])&vol),
        'Bottom Catch 3': ((df['M11_RSI']>(53*1.1))&(df['D1_RSI']<30)&(df['W1_RSI']<30)&(df['D1_TSI_F_S']<-0.5)&vol),
        'Bottom Catch 1': ((df['D1_TSI_F_S']<-0.8)&(df['D1_TSI_F_L']<-0.8)&(df['W1_TSI_F_S']<-0.8)&(df['W1_TSI_F_L']<-0.8)&(df['W2A_TSI_F_S']<-0.8)&(df['M1_TSI_F_S']<-0.8)&vol),
        'Bottom Catch 2': ((df['D1_TSI_F_S']<-0.88)&(df['D1_TSI_F_L']<-0.88)&(df['W1_TSI_F_S']<-0.88)&(df['W1_TSI_F_L']<-0.88)&(df['W2A_TSI_F_S']<-0.88)&(df['M1_TSI_F_S']<-0.88)&vol),
        'Oversold Uptrend': ((df['D1_RSI']<35)&(df['M1_RSI']>53)&(df['M11_RSI']>58)&vol),
        'Trailing Stop Sell': ((df['D1_TSI_F_S']>0.8)&(df['D1_TSI_F_L']>0.8)&(df['W1_TSI_F_S']>0.8)&(df['W2A_TSI_F_S']>0.8)&(df['M1_TSI_F_S']>0.8)&vol),
        'Sell Point': ((df['D1_TSI_F_S']>0.9)&(df['D1_TSI_F_L']>0.9)&(df['W1_TSI_F_S']>0.9)&(df['W2A_TSI_F_S']>0.9)&(df['M1_TSI_F_S']>0.9)&vol&(df['D1_RSI']>75)&(df['W1_RSI']>75)&(df['M1_RSI']>75)),
        'Short VN30': ((df['D1_TSI_F_S']>0.87)&(df['D1_TSI_F_L']>0.87)&(df['W1_TSI_F_S']>0.87)&(df['W2A_TSI_F_S']>0.87)&(df['M1_TSI_F_S']>0.87)&vol&(df['tickerid']=='VN30F1M'))
    }
    
    signals = {}
    for name, mask in masks.items():
        res = df[mask].copy()
        if not res.empty:
            out = pd.DataFrame()
            out['Date'] = res['Date']
            out['Tickerid'] = res['tickerid']
            out['Close'] = res['close'].round(2)
            out['DSP'] = res['D1_DSP'].round(2)
            out['Delta'] = res['D1_MID'].round(2)
            signals[name] = out
    return signals