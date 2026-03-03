import sys
import os
import types

# Create mock modules to bypass import errors
duckdb_mock = types.ModuleType("duckdb")
sys.modules["duckdb"] = duckdb_mock

pandas_mock = types.ModuleType("pandas")
class MockSeries: pass
class MockDataFrame: pass
pandas_mock.Series = MockSeries
pandas_mock.DataFrame = MockDataFrame
sys.modules["pandas"] = pandas_mock


anthropic_mock = types.ModuleType("anthropic")
class MockAnthropic: pass
anthropic_mock.Anthropic = MockAnthropic
sys.modules["anthropic"] = anthropic_mock

smartapi_mock = types.ModuleType("smartapi")
class MockSmartConnect: pass
smartapi_mock.SmartConnect = MockSmartConnect
sys.modules["smartapi"] = smartapi_mock

websocket_mock = types.ModuleType("websocket")
class MockWebSocketApp: pass
websocket_mock.WebSocketApp = MockWebSocketApp
sys.modules["websocket"] = websocket_mock

# Mock DB methods used in code
class MockDB:
    def get_daily_pnl(self): return -500.0
    def get_open_positions(self): return []
    def get_daily_capital(self, date=None): return {'current_capital': 100000.0, 'peak_capital': 100000.0}
    def get_latest_regime(self): return {'regime': 'TRENDING_UP', 'veto': False, 'timestamp': __import__('datetime').datetime.now()}
    def get_latest_candles(self, symbol, count): return [{'close': 100, 'volume': 1000}] * count
    def insert_confidence_score(self, **kwargs): pass
    def close(self): pass

from db import local_duck
local_duck.get_db = lambda: MockDB()

# Now import main
os.environ["PAPER_TRADE"] = "true"
os.environ["ANTHROPIC_API_KEY"] = "mock"
os.environ["DUCKDB_PATH"] = "mock"
os.environ["LOG_LEVEL"] = "DEBUG"
os.environ["LOG_FILE_PATH"] = "mock.log"
os.environ["THRESHOLDS_CONFIG_PATH"] = "./config/thresholds.json"
os.environ["ANGEL_API_KEY"] = "mock"
os.environ["ANGEL_CLIENT_ID"] = "mock"
os.environ["ANGEL_PASSWORD"] = "mock"
os.environ["ANGEL_TOTP_SECRET"] = "mock"

sys.path.insert(0, os.path.abspath("."))
import main

print("Initializing Orchestrator in Test Mode...")
orchestrator = main.AntigravityOrchestrator()

# Test Watchdog Startup
print("Testing Watchdog startup...")
orchestrator._start_watchdog()
print("Watchdog healthy:", orchestrator.watchdog.is_healthy())

# Test Pre market formulation
print("Testing PreMarket agent...")
orchestrator.pre_market_agent = __import__('agents.pre_market_agent', fromlist=['']).PreMarketAgent()
print(orchestrator.pre_market_agent.generate_daily_brief())

# Test Order Manager
print("Testing Order Manager dummy initialization...")
from core.order_manager import get_order_manager
orchestrator.order_manager = get_order_manager(MockSmartConnect())
print("Order Manager wired successfully")

print("All components loaded and wired without syntax errors.")
orchestrator.shutdown()
