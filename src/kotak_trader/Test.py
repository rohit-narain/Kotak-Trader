from kotak_trader.auth import get_authenticated_client

client = get_authenticated_client()


client.get_history(symbol='NSE:RELIANCE', interval='1d', from_date='2023-01-01', to_date='2023-12-31')
