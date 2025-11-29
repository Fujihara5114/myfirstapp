import math
import numpy as np

def rma(true_range, length):
    # Calculate RMA using EMA
    return true_range.ewm(alpha=1 / length, min_periods=length, adjust=False).mean()

def rsi(prices, n):
    delta = prices.diff()
    gain = delta.where(delta > 0, 0)
    loss = -delta.where(delta < 0, 0)
    avg_gain = gain.rolling(n).mean()
    avg_loss = loss.rolling(n).mean()
    rs = rma(gain,n) / rma(loss,n)
    return round(100 - (100 / (1 + rs)),2)

def tsi(close: list,periods: int):
    sumX = (periods - 1) * periods / 2
    sumXX = (periods - 1) * periods * (2 * periods - 1) / 6
    invertedPeriodSumXSumX = 1 / periods * sumX * sumX
    ans = []
    for z in range(0,len(close)): 
        if z==0:
            close2 = close[-periods::]
        else:
            close2 = close[-z-1-periods:-z]
        s = 0.0
        i = 0.0
        t = 0.0
        if len(close2) < periods:
            ans.append(np.nan)
        else:        
            for n in range(0,periods):
                o = close2[-n-1]
                s += (periods-n-1) * o
                i += o * o
                t += o

            a = s - 1 / periods * sumX * t
            l = (sumXX - invertedPeriodSumXSumX) * (i - 1 / periods * t * t)
            if l < 0:
                ans.append(0) if a == 0 else (ans.append(1) if a > 0 else ans.append(-1))
            elif l==0:
                ans.append(np.nan)
            else:
                ans.append(a / math.sqrt(l))
    return list(reversed(ans))

def tsi_f(close: list,periods: int):
    sumX = (periods - 1) * periods / 2
    sumXX = (periods - 1) * periods * (2 * periods - 1) / 6
    invertedPeriodSumXSumX = 1 / periods * sumX * sumX
    ans = []

    for z in range(0,len(close)): #chay tu ele 0 den ele cuoi cua list
        if z==0: #doan nay generate các tập hợp con có số phần tử = số periods cần tính TSI
            close2 = close[-periods+1::]
            close2.append(close[-1])
        else:
            close2 = close[-z-1-periods:-z]
        s = 0.0
        i = 0.0
        t = 0.0
        if len(close2) < periods:
            ans.append(np.nan)
        else:        
            for n in range(0,periods): #n chạy từ 0 đến periods - 1
                o = close2[-n-1]
                s += (periods-n-1) * o
                i += o * o
                t += o
            
            a = s - 1 / periods * sumX * t
            l = (sumXX - invertedPeriodSumXSumX) * (i - 1 / periods * t * t)

            if l < 0:
                ans.append(0) if a == 0 else (ans.append(1) if a > 0 else ans.append(-1))
            elif l==0:
                ans.append(np.nan)
            else:
                ans.append(a / math.sqrt(l))
    return list(reversed(ans))

def dynamic_sp(price,target,period):
    delta = price.diff()
    gain = delta.where(delta > 0, 0)
    loss = -delta.where(delta < 0, 0)
    alpha = 1/period
    rma_gain = rma(gain,period)
    rma_loss = rma(loss,period)
    rs = rma_gain/rma_loss
    
    c_rsi = (rsi(price,period)-target) + 100/(1+rs)
    
    return round(((c_rsi*(1-alpha)*rma_gain)/(100-c_rsi)+(alpha-1)*rma_loss)/alpha,2)
    

def sma(val,period):
    return val.rolling(period).mean()



