from __future__ import annotations

import logging
import queue
import signal
import threading
import time
import pandas as pd
from datetime import datetime, time as dt_time
from zoneinfo import ZoneInfo
import json

from kotak_trader.auth import get_authenticated_client
from kotak_trader.database import create_database, get_connection
from kotak_trader.market_data_loader import MarketDataWriter

client = get_authenticated_client()

holding_response = client.holdings()
holding_df = pd.DataFrame(holding_response['data'])
holding_df.to_csv('outputs/holding_report.csv', index=False)

position_response = client.positions()
position_df = pd.DataFrame(position_response['data'])
position_df.to_csv('outputs/position_report.csv', index=False)

funds_response = client.limits()
json.dump(funds_response, open('outputs/funds_report.csv', 'w'))