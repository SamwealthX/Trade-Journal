var e=`//+------------------------------------------------------------------+
//|                                                  JournalSync.mq5 |
//|  Trade Journal live sync: a READ-ONLY add-on for MetaTrader 5.   |
//|                                                                  |
//|  What it does: when a position of this account is fully closed,  |
//|  it sends that one position (the same figures as one row of the  |
//|  "Positions" table of an MT5 trade-history report) to the        |
//|  journal's relay. While positions are open it reports balance,   |
//|  equity and the open positions, sparingly. Nothing else.         |
//|                                                                  |
//|  What it cannot do: it holds no trading function of any kind.    |
//|  It cannot place, change or close an order or a position, and it |
//|  includes no trading library. It reads the account's history and |
//|  state and sends them out over HTTPS. Your broker password is    |
//|  never read: MetaTrader does not give it to any add-on.          |
//|                                                                  |
//|  Set-up (details: docs/LIVE_SYNC_OWNER_STEPS.md):                |
//|   1. Tools > Options > Expert Advisors > "Allow WebRequest for   |
//|      listed URL": add the relay's address (the RelayUrl below).  |
//|   2. Attach this add-on to ANY ONE chart of the account.         |
//|   3. Paste the sync token from the journal into "SyncToken".     |
//|                                                                  |
//|  The JSON it sends is described by ONE file that the relay and   |
//|  the simulator read: worker/protocol/ingest.schema.json.         |
//+------------------------------------------------------------------+
#property copyright "Trade Journal"
#property version   "1.00"
#property description "Read-only live sync for the Trade Journal. Sends closed positions, balance and equity to the journal's relay. Holds no trading function."

input string SyncToken         = "";                                  // Sync token (from the journal: Settings > MT5 Sync)
input string RelayUrl          = "https://journal-relay.example.workers.dev";   // Relay address (must also be allowed in Tools > Options)
input int    BackfillDays      = 0;                                   // On first start, also send trades closed in the last N days (0 to 90)
input bool   SendOpenPositions = true;                                // Report open positions with balance / equity

#define PROTOCOL_VERSION   1
#define BATCH_SIZE         50
#define TIMER_SECONDS      5
#define LIVE_MIN_SECONDS   60        // open positions + balance / equity: at most once a minute...
#define LIVE_MOVE_PART     0.001     // ...and only when equity moved by 0.1% of balance since the last send
#define HEARTBEAT_SECONDS  900       // otherwise one heartbeat every 15 minutes
#define REQUEST_TIMEOUT_MS 10000

struct ClosedPos
  {
   long              id;
   string            symbol;
   bool              buy;
   double            volIn;
   double            volOut;
   double            openValue;
   double            closeValue;
   datetime          openTime;
   datetime          closeTime;
   double            sl;
   double            tp;
   double            slOpen;
   double            commission;
   double            swap;
   double            profit;
   bool              bySl;
   bool              hasIn;
  };

int      g_backoff[4]     = {5, 30, 120, 600};   // seconds to wait after the 1st, 2nd, 3rd and every later failure
int      g_failures       = 0;
datetime g_nextTry        = 0;
bool     g_scanNeeded     = true;                // history must be read (start, a new deal, or a failed send)
datetime g_lastSentClose  = 0;                   // close time of the newest position the relay accepted
long     g_sentAtLast[];                         // tickets already accepted whose close time equals g_lastSentClose
datetime g_lastLiveSend   = 0;
datetime g_lastContact    = 0;
double   g_lastEquitySent = 0.0;
string   g_lastOpenKey    = "";
string   g_status         = "Starting";
string   g_lastError      = "";
string   g_lastSentText   = "nothing yet";
string   g_url            = "";
bool     g_configOk       = false;

//+------------------------------------------------------------------+
string GvName()
  {
   return "JournalSync_" + IntegerToString(AccountInfoInteger(ACCOUNT_LOGIN)) + "_lastClose";
  }
//+------------------------------------------------------------------+
int OnInit()
  {
   g_configOk = false;
   g_url = RelayUrl;
   StringTrimLeft(g_url);
   StringTrimRight(g_url);
   while(StringLen(g_url) > 0 && StringGetCharacter(g_url, StringLen(g_url) - 1) == '/')
      g_url = StringSubstr(g_url, 0, StringLen(g_url) - 1);
   if(StringFind(g_url, "https://") != 0)
     {
      g_status = "Not started";
      g_lastError = "The relay address must start with https://";
      ShowStatus();
      return(INIT_SUCCEEDED);
     }
   if(StringLen(SyncToken) < 10 || StringFind(SyncToken, "tjl_") != 0)
     {
      g_status = "Not started";
      g_lastError = "Paste the sync token from the journal (Settings > MT5 Sync) into SyncToken";
      ShowStatus();
      return(INIT_SUCCEEDED);
     }
   g_url = g_url + "/v1/ingest";
   g_configOk = true;

   // where to continue from: the close time of the newest position already accepted (kept by the terminal across restarts)
   string gv = GvName();
   if(GlobalVariableCheck(gv))
      g_lastSentClose = (datetime)(long)GlobalVariableGet(gv);
   else
     {
      int days = BackfillDays;
      if(days < 0)
         days = 0;
      if(days > 90)
         days = 90;
      g_lastSentClose = TimeTradeServer() - (datetime)(days * 86400);
      GlobalVariableSet(gv, (double)(long)g_lastSentClose);
     }
   ArrayResize(g_sentAtLast, 0);
   g_scanNeeded = true;
   g_failures = 0;
   g_nextTry = 0;
   g_status = "Waiting for the relay";
   g_lastError = "";
   EventSetTimer(TIMER_SECONDS);
   ShowStatus();
   return(INIT_SUCCEEDED);
  }
//+------------------------------------------------------------------+
void OnDeinit(const int reason)
  {
   EventKillTimer();
   Comment("");
  }
//+------------------------------------------------------------------+
//| A deal was added to the account's history: read it soon.         |
//+------------------------------------------------------------------+
void OnTradeTransaction(const MqlTradeTransaction &trans, const MqlTradeRequest &request, const MqlTradeResult &result)
  {
   if(trans.type == TRADE_TRANSACTION_DEAL_ADD)
      g_scanNeeded = true;
  }
//+------------------------------------------------------------------+
void OnTick()
  {
  }
//+------------------------------------------------------------------+
void OnTimer()
  {
   if(!g_configOk)
      return;
   datetime now = TimeLocal();
   if(now < g_nextTry)
     {
      ShowStatus();
      return;
     }
   bool sent = false;
   if(g_scanNeeded)
     {
      if(!SendClosed(sent))
        {
         ShowStatus();
         return;
        }
     }
   if(!sent)
      MaybeSendLive();
   ShowStatus();
  }
//+------------------------------------------------------------------+
//| JSON helpers                                                     |
//+------------------------------------------------------------------+
string JsonText(const string s)
  {
   string text = "\\"";
   int n = StringLen(s);
   for(int i = 0; i < n; i++)
     {
      ushort c = StringGetCharacter(s, i);
      if(c == '"')
         text += "\\\\\\"";
      else
         if(c == '\\\\')
            text += "\\\\\\\\";
         else
            if(c < 32)
               text += " ";
            else
               text += ShortToString(c);
     }
   return text + "\\"";
  }
//+------------------------------------------------------------------+
string Num(const double v, const int digits)
  {
   if(!MathIsValidNumber(v))
      return "0";
   return DoubleToString(v, digits);
  }
//+------------------------------------------------------------------+
//| A price as the report prints it; "" when there is none.          |
//+------------------------------------------------------------------+
string PriceText(const double v, const int digits)
  {
   if(v <= 0.0 || !MathIsValidNumber(v))
      return "\\"\\"";
   return "\\"" + DoubleToString(v, digits) + "\\"";
  }
//+------------------------------------------------------------------+
string TimeText(const datetime t)
  {
   return "\\"" + TimeToString(t, TIME_DATE | TIME_SECONDS) + "\\"";   // the server's wall clock: YYYY.MM.DD HH:MM:SS
  }
//+------------------------------------------------------------------+
int SymbolDigits(const string symbol)
  {
   long d = 5;
   if(!SymbolInfoInteger(symbol, SYMBOL_DIGITS, d))
      d = 5;
   return (int)d;
  }
//| A volume with as many decimals as the symbol's volume step needs |
//| (two for most symbols; 0.001-lot symbols need three).            |
//+------------------------------------------------------------------+
string VolumeText(const string symbol, const double v)
  {
   int digits = 2;
   double step = 0.0;
   if(SymbolInfoDouble(symbol, SYMBOL_VOLUME_STEP, step) && step > 0.0)
     {
      double x = step;
      int d = 0;
      while(d < 8 && MathAbs(x - MathRound(x)) > 0.000000001)
        {
         x *= 10.0;
         d++;
        }
      if(d > digits)
         digits = d;
     }
   return "\\"" + DoubleToString(v, digits) + "\\"";
  }
//+------------------------------------------------------------------+
//| The server clock's offset from UTC, in minutes, now.             |
//+------------------------------------------------------------------+
int UtcOffsetMinutes()
  {
   double diff = (double)(TimeTradeServer() - TimeGMT()) / 60.0;
   int q = (int)MathRound(diff / 15.0) * 15;   // real offsets are whole quarters of an hour; this absorbs a PC clock that is a little off
   if(q < -840)
      q = -840;
   if(q > 840)
      q = 840;
   return q;
  }
//+------------------------------------------------------------------+
string AccountJson()
  {
   string s = "{";
   s += "\\"login\\":" + JsonText(IntegerToString(AccountInfoInteger(ACCOUNT_LOGIN)));
   s += ",\\"server\\":" + JsonText(AccountInfoString(ACCOUNT_SERVER));
   s += ",\\"company\\":" + JsonText(AccountInfoString(ACCOUNT_COMPANY));
   s += ",\\"currency\\":" + JsonText(AccountInfoString(ACCOUNT_CURRENCY));
   s += ",\\"utcOffsetMin\\":" + IntegerToString(UtcOffsetMinutes());
   s += "}";
   return s;
  }
//+------------------------------------------------------------------+
string LiveJson()
  {
   return "{\\"balance\\":" + Num(AccountInfoDouble(ACCOUNT_BALANCE), 2) + ",\\"equity\\":" + Num(AccountInfoDouble(ACCOUNT_EQUITY), 2) + "}";
  }
//+------------------------------------------------------------------+
//| The open positions (read only) and a key that changes when the   |
//| set of open positions changes.                                   |
//+------------------------------------------------------------------+
string OpenJson(string &key)
  {
   string s = "[";
   key = "";
   int total = PositionsTotal();
   int written = 0;
   for(int i = 0; i < total && written < 100; i++)
     {
      ulong ticket = PositionGetTicket(i);
      if(ticket == 0)
         continue;
      string symbol = PositionGetString(POSITION_SYMBOL);
      int digits = SymbolDigits(symbol);
      bool buy = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY);
      if(written > 0)
         s += ",";
      s += "{\\"ticket\\":" + JsonText(IntegerToString((long)ticket));
      s += ",\\"symbol\\":" + JsonText(symbol);
      s += ",\\"type\\":" + (buy ? "\\"buy\\"" : "\\"sell\\"");
      s += ",\\"volume\\":" + VolumeText(symbol, PositionGetDouble(POSITION_VOLUME));
      s += ",\\"openTime\\":" + TimeText((datetime)PositionGetInteger(POSITION_TIME));
      s += ",\\"openPrice\\":" + PriceText(PositionGetDouble(POSITION_PRICE_OPEN), digits);
      s += ",\\"sl\\":" + PriceText(PositionGetDouble(POSITION_SL), digits);
      s += ",\\"tp\\":" + PriceText(PositionGetDouble(POSITION_TP), digits);
      s += ",\\"profit\\":" + Num(PositionGetDouble(POSITION_PROFIT), 2);
      s += "}";
      key += IntegerToString((long)ticket) + ";";
      written++;
     }
   return s + "]";
  }
//+------------------------------------------------------------------+
//| One fully closed position from the account's history, built from |
//| its deals exactly as the report's Positions table is.            |
//| false = not (yet) a fully closed position.                       |
//+------------------------------------------------------------------+
bool BuildPosition(const long id, ClosedPos &p)
  {
   p.id = id;
   p.symbol = "";
   p.buy = true;
   p.volIn = 0.0;
   p.volOut = 0.0;
   p.openValue = 0.0;
   p.closeValue = 0.0;
   p.openTime = 0;
   p.closeTime = 0;
   p.sl = 0.0;
   p.tp = 0.0;
   p.slOpen = 0.0;
   p.commission = 0.0;
   p.swap = 0.0;
   p.profit = 0.0;
   p.bySl = false;
   p.hasIn = false;
   if(!HistorySelectByPosition(id))
      return false;
   int deals = HistoryDealsTotal();
   for(int i = 0; i < deals; i++)
     {
      ulong d = HistoryDealGetTicket(i);
      if(d == 0)
         continue;
      long type = HistoryDealGetInteger(d, DEAL_TYPE);
      if(type != DEAL_TYPE_BUY && type != DEAL_TYPE_SELL)
         continue;
      long entry = HistoryDealGetInteger(d, DEAL_ENTRY);
      double vol = HistoryDealGetDouble(d, DEAL_VOLUME);
      double price = HistoryDealGetDouble(d, DEAL_PRICE);
      datetime t = (datetime)HistoryDealGetInteger(d, DEAL_TIME);
      p.commission += HistoryDealGetDouble(d, DEAL_COMMISSION) + HistoryDealGetDouble(d, DEAL_FEE);
      p.swap += HistoryDealGetDouble(d, DEAL_SWAP);
      p.profit += HistoryDealGetDouble(d, DEAL_PROFIT);
      if(entry == DEAL_ENTRY_IN)
        {
         if(!p.hasIn)
           {
            p.hasIn = true;
            p.buy = (type == DEAL_TYPE_BUY);
            p.openTime = t;
            p.symbol = HistoryDealGetString(d, DEAL_SYMBOL);
           }
         p.volIn += vol;
         p.openValue += vol * price;
        }
      else
         if(entry == DEAL_ENTRY_OUT || entry == DEAL_ENTRY_OUT_BY)
           {
            p.volOut += vol;
            p.closeValue += vol * price;
            if(t >= p.closeTime)
              {
               p.closeTime = t;
               p.sl = HistoryDealGetDouble(d, DEAL_SL);
               p.tp = HistoryDealGetDouble(d, DEAL_TP);
               string comment = HistoryDealGetString(d, DEAL_COMMENT);
               p.bySl = (HistoryDealGetInteger(d, DEAL_REASON) == DEAL_REASON_SL) || (StringFind(comment, "[sl") == 0);
              }
           }
         else
            return false;   // a reversal on a netting account: one deal closes and opens; not sent (use the report import for such accounts)
     }
   if(!p.hasIn || p.volOut <= 0.0 || p.closeTime == 0)
      return false;
   if(MathAbs(p.volIn - p.volOut) > 0.00000001)
      return false;                                   // partly closed: it is sent once, when the last part is closed
   if(PositionSelectByTicket((ulong)id))
      return false;                                   // still open
   // the stop loss of the OPENING order (the position's ticket is its opening order's ticket): the journal's risk and R come from it
   if(HistoryOrderSelect((ulong)id))
      p.slOpen = HistoryOrderGetDouble((ulong)id, ORDER_SL);
   return true;
  }
//+------------------------------------------------------------------+
string ClosedJson(const ClosedPos &p)
  {
   int digits = SymbolDigits(p.symbol);
   string s = "{";
   s += "\\"ticket\\":" + JsonText(IntegerToString(p.id));
   s += ",\\"symbol\\":" + JsonText(p.symbol);
   s += ",\\"type\\":" + (p.buy ? "\\"buy\\"" : "\\"sell\\"");
   s += ",\\"volume\\":" + VolumeText(p.symbol, p.volIn);
   s += ",\\"openTime\\":" + TimeText(p.openTime);
   s += ",\\"openPrice\\":" + PriceText(p.openValue / p.volIn, digits);
   s += ",\\"closeTime\\":" + TimeText(p.closeTime);
   s += ",\\"closePrice\\":" + PriceText(p.closeValue / p.volOut, digits);
   s += ",\\"sl\\":" + PriceText(p.sl, digits);
   s += ",\\"tp\\":" + PriceText(p.tp, digits);
   s += ",\\"slOpen\\":" + Num(p.slOpen > 0.0 ? p.slOpen : 0.0, digits);
   s += ",\\"commission\\":" + Num(p.commission, 2);
   s += ",\\"swap\\":" + Num(p.swap, 2);
   s += ",\\"profit\\":" + Num(p.profit, 2);
   s += ",\\"closedBySl\\":" + (p.bySl ? "true" : "false");
   s += "}";
   return s;
  }
//+------------------------------------------------------------------+
bool AlreadySent(const long id)
  {
   int n = ArraySize(g_sentAtLast);
   for(int i = 0; i < n; i++)
      if(g_sentAtLast[i] == id)
         return true;
   return false;
  }
//+------------------------------------------------------------------+
//| POST one JSON body. Returns the HTTP status, or -1.              |
//+------------------------------------------------------------------+
int Post(const string body)
  {
   char data[];
   char answer[];
   string answerHeaders = "";
   int len = StringToCharArray(body, data, 0, WHOLE_ARRAY, CP_UTF8);
   if(len > 0)
      ArrayResize(data, len - 1);   // without the terminating zero
   string headers = "Content-Type: application/json\\r\\nAuthorization: Bearer " + SyncToken + "\\r\\n";
   ResetLastError();
   int status = WebRequest("POST", g_url, headers, REQUEST_TIMEOUT_MS, data, answer, answerHeaders);
   if(status == -1)
     {
      int err = GetLastError();
      if(err == 4014)
         g_lastError = "The relay address is not allowed yet: Tools > Options > Expert Advisors > Allow WebRequest, add " + RelayUrl;
      else
         g_lastError = "No connection to the relay (error " + IntegerToString(err) + ")";
      return -1;
     }
   if(status == 200)
     {
      g_lastError = "";
      g_lastContact = TimeLocal();
      return status;
     }
   if(status == 401)
      g_lastError = "The sync token is not accepted (revoked or mistyped). Create a new one in the journal.";
   else
      if(status == 409)
         g_lastError = "This sync token belongs to another MT5 account. Create one for this account in the journal.";
      else
         if(status == 429)
            g_lastError = "The relay is holding too many trades. Open the journal so it can collect them.";
         else
            g_lastError = "The relay answered " + IntegerToString(status);
   return status;
  }
//+------------------------------------------------------------------+
void Failed()
  {
   int i = g_failures;
   if(i > 3)
      i = 3;
   g_nextTry = TimeLocal() + (datetime)g_backoff[i];
   g_failures++;
   g_scanNeeded = true;       // after any failed send the history is read again from the last accepted position
   g_status = "Waiting to retry";
  }
//+------------------------------------------------------------------+
//| Read the history from the last accepted close time and send what |
//| is missing, 50 per request, oldest first.                        |
//| Returns false after a failure (the timer waits and retries).     |
//+------------------------------------------------------------------+
bool SendClosed(bool &sentSomething)
  {
   sentSomething = false;
   datetime from = g_lastSentClose;
   if(!HistorySelect(from, TimeTradeServer() + 86400))
     {
      g_lastError = "The account history is not available yet";
      Failed();
      return false;
     }
   // 1. the positions that have a closing deal at or after the last accepted close time
   long ids[];
   int count = 0;
   int deals = HistoryDealsTotal();
   for(int i = 0; i < deals; i++)
     {
      ulong d = HistoryDealGetTicket(i);
      if(d == 0)
         continue;
      long entry = HistoryDealGetInteger(d, DEAL_ENTRY);
      if(entry != DEAL_ENTRY_OUT && entry != DEAL_ENTRY_OUT_BY)
         continue;
      long id = HistoryDealGetInteger(d, DEAL_POSITION_ID);
      if(id <= 0)
         continue;
      bool known = false;
      for(int k = 0; k < count; k++)
         if(ids[k] == id)
           {
            known = true;
            break;
           }
      if(known)
         continue;
      ArrayResize(ids, count + 1, 64);
      ids[count] = id;
      count++;
     }
   // 2. each of them, complete, when it is fully closed and not accepted before
   ClosedPos list[];
   int n = 0;
   for(int k = 0; k < count; k++)
     {
      ClosedPos p;
      if(!BuildPosition(ids[k], p))
         continue;
      if(p.closeTime < g_lastSentClose)
         continue;
      if(p.closeTime == g_lastSentClose && AlreadySent(p.id))
         continue;
      ArrayResize(list, n + 1, 64);
      list[n] = p;
      n++;
     }
   // 3. oldest first
   for(int a = 1; a < n; a++)
     {
      ClosedPos x = list[a];
      int b = a - 1;
      while(b >= 0 && (list[b].closeTime > x.closeTime || (list[b].closeTime == x.closeTime && list[b].id > x.id)))
        {
         list[b + 1] = list[b];
         b--;
        }
      list[b + 1] = x;
     }
   // 4. 50 per request
   int done = 0;
   while(done < n)
     {
      int upto = done + BATCH_SIZE;
      if(upto > n)
         upto = n;
      string key = "";
      string body = "{\\"v\\":" + IntegerToString(PROTOCOL_VERSION) + ",\\"source\\":\\"ea\\",\\"account\\":" + AccountJson() + ",\\"closed\\":[";
      for(int i = done; i < upto; i++)
        {
         if(i > done)
            body += ",";
         body += ClosedJson(list[i]);
        }
      body += "],\\"live\\":" + LiveJson();
      if(SendOpenPositions)
         body += ",\\"open\\":" + OpenJson(key);
      body += "}";
      if(Post(body) != 200)
        {
         Failed();
         return false;
        }
      // accepted: remember where to continue from
      datetime newest = list[upto - 1].closeTime;
      if(newest != g_lastSentClose)
         ArrayResize(g_sentAtLast, 0);
      for(int i = done; i < upto; i++)
         if(list[i].closeTime == newest)
           {
            int m = ArraySize(g_sentAtLast);
            ArrayResize(g_sentAtLast, m + 1, 16);
            g_sentAtLast[m] = list[i].id;
           }
      g_lastSentClose = newest;
      GlobalVariableSet(GvName(), (double)(long)g_lastSentClose);
      g_lastSentText = IntegerToString(upto - done) + " closed trade" + ((upto - done) == 1 ? "" : "s") + " at " + TimeToString(TimeLocal(), TIME_MINUTES);
      g_lastLiveSend = TimeLocal();
      g_lastEquitySent = AccountInfoDouble(ACCOUNT_EQUITY);
      g_lastOpenKey = key;
      sentSomething = true;
      done = upto;
     }
   g_scanNeeded = false;
   g_failures = 0;
   g_status = "Connected";
   return true;
  }
//+------------------------------------------------------------------+
//| Balance / equity and the open positions, sparingly; otherwise a  |
//| heartbeat every 15 minutes.                                      |
//+------------------------------------------------------------------+
void MaybeSendLive()
  {
   datetime now = TimeLocal();
   bool heartbeat = (g_lastContact == 0 || now - g_lastContact >= HEARTBEAT_SECONDS);
   bool live = false;
   string key = "";
   string openJson = "";
   if(SendOpenPositions)
     {
      openJson = OpenJson(key);
      if(now - g_lastLiveSend >= LIVE_MIN_SECONDS)
        {
         double balance = AccountInfoDouble(ACCOUNT_BALANCE);
         double equity = AccountInfoDouble(ACCOUNT_EQUITY);
         bool moved = (PositionsTotal() > 0 && MathAbs(equity - g_lastEquitySent) >= MathAbs(balance) * LIVE_MOVE_PART);
         bool changed = (key != g_lastOpenKey);   // a position was opened or closed
         live = moved || changed;
        }
     }
   if(!live && !heartbeat)
      return;
   string body = "{\\"v\\":" + IntegerToString(PROTOCOL_VERSION) + ",\\"source\\":\\"ea\\",\\"account\\":" + AccountJson() + ",\\"live\\":" + LiveJson();
   if(SendOpenPositions)
      body += ",\\"open\\":" + openJson;
   body += "}";
   if(Post(body) != 200)
     {
      Failed();
      return;
     }
   g_failures = 0;
   g_status = "Connected";
   if(heartbeat)
      g_scanNeeded = true;   // with every heartbeat the history is read once more, in case a deal notice was missed
   g_lastLiveSend = now;
   g_lastEquitySent = AccountInfoDouble(ACCOUNT_EQUITY);
   g_lastOpenKey = key;
  }
//+------------------------------------------------------------------+
//| The chart comment: connected / last sent / last error.           |
//+------------------------------------------------------------------+
void ShowStatus()
  {
   string s = "Trade Journal live sync (read-only)\\n";
   s += "Status: " + g_status + "\\n";
   s += "Last sent: " + g_lastSentText + "\\n";
   if(g_lastContact > 0)
      s += "Last contact: " + TimeToString(g_lastContact, TIME_MINUTES) + "\\n";
   if(g_lastError != "")
     {
      s += "Problem: " + g_lastError + "\\n";
      if(g_nextTry > TimeLocal())
         s += "Next try: " + TimeToString(g_nextTry, TIME_MINUTES | TIME_SECONDS) + "\\n";
     }
   Comment(s);
  }
//+------------------------------------------------------------------+
`;export{e as default};