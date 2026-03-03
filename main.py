"""
Project Antigravity - Main Entry Point
Version: 3.0

Production-grade Nifty 50 options trading bot with AI-powered regime detection.

Startup Sequence (CRITICAL ORDER):
1. Load configuration and environment variables
2. Initialize databases (DuckDB local + Supabase cloud)
3. Start Watchdog agent (MUST be first - safety monitor)
4. Verify Watchdog health (5-second wait)
5. Run Pre-Market Agent (if 9:00 AM - GIFT Nifty + India VIX)
6. Start WebSocket Data Streamer (tick ingestion + StrikeShifter)
7. Start Regime Analyst (60-second loop, Claude Sonnet 4.6)
15. 8. Main signal processing loop (15-minute candle close)

Threading Architecture:
- Main thread: Signal processing + coordination
- Watchdog thread: Independent safety monitoring (10s interval)
- Regime Analyst thread: AI classification (60s interval)
- Data Streamer thread: WebSocket tick ingestion
- Candle Aggregator thread: 15-min OHLCV aggregation

Kill Switch:
- CTRL+C: Graceful shutdown (close positions, sync data)
- Daily loss cap: Auto-shutdown and block new signals
"""

import os
import sys
import time
import signal
import threading
from datetime import datetime, time as dt_time
from pathlib import Path
from typing import Optional, Dict, Any
import json

# Add project root to path
project_root = Path(__file__).parent
sys.path.insert(0, str(project_root))

# Load environment variables FIRST
from dotenv import load_dotenv
load_dotenv()

# Import logging first
from utils.logger import get_logger

# Import database managers
from db.local_duck import get_db

# Import agents (Groups 1-3 are complete)
from agents.technical_sniper import TechnicalSniper
from agents.council.chair import CouncilChair

# Conditional imports for GROUP 4 (not yet implemented)
try:
    from agents.data_streamer import DataStreamer, set_data_streamer, StrikeShifter
    from core.websocket_client import AngelOneWebSocketClient, login_and_get_feed_token
    HAS_DATA_LAYER = True
except ImportError:
    HAS_DATA_LAYER = False

try:
    from agents.watchdog import Watchdog
    HAS_WATCHDOG = True
except ImportError:
    HAS_WATCHDOG = False

try:
    from agents.pre_market_agent import PreMarketAgent
    HAS_PRE_MARKET = True
except ImportError:
    HAS_PRE_MARKET = False

try:
    from core.order_manager import OrderManager
    HAS_ORDER_MANAGER = True
except ImportError:
    HAS_ORDER_MANAGER = False

try:
    from core.risk_manager import RiskManager
    HAS_RISK_MANAGER = True
except ImportError:
    HAS_RISK_MANAGER = False


class AntigravityOrchestrator:
    """
    Main orchestrator for Project Antigravity.

    Manages lifecycle of all agents and ensures correct startup sequence.
    """

    def __init__(self):
        """Initialize orchestrator and load configuration."""
        self.logger = get_logger()
        self.db = get_db()
        self.config = self._load_config()

        # Agent instances
        self.technical_sniper: Optional[TechnicalSniper] = None
        self.regime_analyst: Optional[CouncilChair] = None
        self.data_streamer = None
        self.watchdog = None
        self.pre_market_agent = None
        self.order_manager = None
        self.risk_manager = None

        # Threading
        self.threads: Dict[str, threading.Thread] = {}
        self.shutdown_event = threading.Event()

        # System state
        self.is_paper_trading = os.getenv("PAPER_TRADE", "true").lower() == "true"
        self.mock_capital = 100000.0
        self.india_vix = 15.0  # Baseline VIX until streamer starts

        self.logger.info("Antigravity Orchestrator initialized", context={
            "paper_trading": self.is_paper_trading,
            "has_data_layer": HAS_DATA_LAYER,
            "has_watchdog": HAS_WATCHDOG,
            "has_order_manager": HAS_ORDER_MANAGER
        })

    def _load_config(self) -> dict:
        """Load configuration from thresholds.json."""
        config_path = os.getenv("THRESHOLDS_CONFIG_PATH", "./config/thresholds.json")

        if not os.path.exists(config_path):
            raise FileNotFoundError(f"Configuration file not found: {config_path}")

        with open(config_path, 'r') as f:
            config = json.load(f)

        self.logger.info("Configuration loaded", context={
            "version": config.get("version"),
            "paper_trading_enabled": config.get("paper_trading", {}).get("enabled", False)
        })

        return config

    def _validate_environment(self) -> None:
        """
        Validate that all required environment variables are set.

        Raises:
            ValueError: If required credentials are missing
        """
        required_vars = [
            "ANTHROPIC_API_KEY",  # Required for Regime Analyst
            "DUCKDB_PATH",
            "LOG_LEVEL",
            "LOG_FILE_PATH"
        ]

        # Additional required vars for live trading
        if not self.is_paper_trading:
            required_vars.extend([
                "ANGEL_API_KEY",
                "ANGEL_CLIENT_ID",
                "ANGEL_PASSWORD",
                "ANGEL_TOTP_SECRET"
            ])

        missing = [var for var in required_vars if not os.getenv(var)]

        if missing:
            raise ValueError(f"Missing required environment variables: {', '.join(missing)}")

        self.logger.info("Environment validation passed", context={
            "paper_trading": self.is_paper_trading
        })

    def _initialize_databases(self) -> None:
        """Initialize DuckDB and Supabase connections."""
        self.logger.info("Initializing databases...")

        # DuckDB is already initialized via get_db() singleton
        # Test connection
        try:
            daily_pnl = self.db.get_daily_pnl()
            self.logger.info("DuckDB connected", context={"today_pnl": daily_pnl})
        except Exception as e:
            self.logger.error(f"DuckDB initialization failed: {e}")
            raise

        # Initialize Supabase
        try:
            from db.cloud_sync import get_supabase
            self.supabase = get_supabase()
            self.logger.info("Supabase connected for cloud telemetry")
        except Exception as e:
            self.logger.warning(f"Supabase initialization failed, disabling cloud sync: {e}")
            self.supabase = None

        self.logger.info("Databases initialized successfully")

    def _start_watchdog(self) -> None:
        """
        Start Watchdog agent (CRITICAL - must be first).

        Watchdog monitors:
        - Position reconciliation (every 10s)
        - Daily P&L vs loss cap
        - WebSocket health
        - Kill switch state
        """
        if not HAS_WATCHDOG:
            self.logger.warning("Watchdog not available (GROUP 4 not implemented)")
            return

        self.logger.info("Starting Watchdog agent...")

        self.watchdog = Watchdog(
            config=self.config
        )

        watchdog_thread = threading.Thread(
            target=self.watchdog.run_continuous,
            name="WatchdogThread",
            daemon=False  # NOT daemon - must complete cleanup
        )
        watchdog_thread.start()
        self.threads["watchdog"] = watchdog_thread

        # Wait 5 seconds to verify Watchdog is running
        self.logger.info("Waiting 5 seconds for Watchdog health check...")
        time.sleep(5)

        if not self.watchdog.is_healthy():
            raise RuntimeError("Watchdog failed health check - ABORT STARTUP")

        self.logger.info("Watchdog started successfully")

    def _should_run_context_injector(self) -> bool:
        """Returns True if live_council_config.json doesn't exist or is from a previous day."""
        live_config_path = "./data/live_council_config.json"
        if not os.path.exists(live_config_path):
            return True
        try:
            with open(live_config_path, 'r') as f:
                config = json.load(f)
            generated = config.get('generated_at', '')
            if not generated:
                return True
            gen_date = datetime.fromisoformat(generated).date()
            return gen_date < datetime.now().date()
        except Exception:
            return True

    def _run_pre_market_agent(self) -> None:
        """
        Run Pre-Market Agent tasks based on current time window.

        8:28 AM - 8:35 AM → Rebuild live council config from knowledge base
        8:45 AM - 9:10 AM → Validate Zerodha access token (raises on expiry)
        9:00 AM - 9:14 AM → Fetch GIFT Nifty, India VIX, generate market brief
        """
        if not HAS_PRE_MARKET:
            self.logger.info("Pre-Market Agent not available (GROUP 4 not implemented)")
            return

        now = datetime.now()
        hour, minute = now.time().hour, now.time().minute

        # ── Window 0: Context Injector (self-improvement loop) ───────────────
        # Runs in the 8:28-8:35 window OR if config is stale/missing
        if (hour == 8 and 28 <= minute <= 35) or self._should_run_context_injector():
            try:
                from agents.context_injector import build_live_config
                config = build_live_config()
                self.logger.info(
                    "Live council config rebuilt from knowledge base",
                    context={"days_of_data": config.get('days_of_data', 0)}
                )
            except Exception as e:
                self.logger.warning(f"Context injection failed, council will use defaults: {e}")

        self.pre_market_agent = PreMarketAgent(config=self.config)

        # ── Window 1: 8:45–9:10 → Zerodha token validation ─────────────────
        if (hour == 8 and minute >= 45) or (hour == 9 and minute <= 10):
            self.logger.info("Running Zerodha token validation (8:45 - 9:10 AM window)...")
            zerodha_ok = self.pre_market_agent.refresh_zerodha_token()

            # Wire result into DataBrokerManager so Zerodha routes are disabled
            try:
                from core.data_broker_manager import get_data_broker
                data_broker = get_data_broker()
                data_broker.zerodha_enabled = zerodha_ok
                if not zerodha_ok:
                    self.logger.warning(
                        "Zerodha data routes DISABLED for this session. "
                        "All data will come from Angel One."
                    )
            except Exception as e:
                self.logger.warning(f"Could not update DataBrokerManager: {e}")

        # ── Window 2: 9:00–9:14 → Daily market brief ────────────────────────
        if hour == 9 and 0 <= minute <= 14:
            self.logger.info("Running Pre-Market Agent brief (9:00 - 9:14 AM window)...")
            brief = self.pre_market_agent.generate_daily_brief()

            if brief:
                self.logger.info("Pre-market brief generated", context=brief)
                self.india_vix = brief.get('india_vix', 15.0)
                if self.supabase:
                    try:
                        self.supabase.sync_pre_market_brief(brief)
                    except Exception as e:
                        self.logger.warning(f"Could not sync pre-market brief to Supabase: {e}")
            else:
                self.logger.warning("Pre-market brief generation failed")

        if not ((hour == 8 and minute >= 45) or (hour == 9 and minute <= 14)):
            self.logger.info("Skipping Pre-Market Agent (outside pre-market window)", context={
                "current_time": now.strftime("%H:%M")
            })

    def _start_data_streamer(self) -> None:
        """
        Start WebSocket Data Streamer with StrikeShifter.

        Subscribes to:
        - Nifty Spot
        - 8 CE strikes (ATM to ATM+350)
        - 8 PE strikes (ATM to ATM-350)
        """
        if not HAS_DATA_LAYER:
            self.logger.warning("Data Streamer not available (GROUP 2 not implemented)")
            return

        self.logger.info("Starting WebSocket Data Streamer...")

        # Initialize Data Streamer (takes no args)
        self.data_streamer = DataStreamer()
        set_data_streamer(self.data_streamer)

        # Start in separate thread
        streamer_thread = threading.Thread(
            target=self.data_streamer.start,
            name="DataStreamerThread",
            daemon=True
        )
        streamer_thread.start()
        self.threads["data_streamer"] = streamer_thread

        self.logger.info("Data Streamer started successfully")

    def _start_regime_analyst(self) -> None:
        """
        Start Regime Analyst agent (60-second loop).

        Uses Claude Sonnet 4.6 to classify market regime:
        - TRENDING_UP, TRENDING_DOWN, CHOPPY, VOLATILE
        """
        self.logger.info("Starting Regime Analyst agent...")

        self.regime_analyst = CouncilChair()

        # Define VIX callback
        def get_current_vix() -> float:
            return self.get_realtime_vix()

        # Start in separate thread
        regime_thread = threading.Thread(
            target=self.regime_analyst.run_continuous,
            args=(get_current_vix,),
            name="CouncilChairThread",
            daemon=True
        )
        regime_thread.start()
        self.threads["regime_analyst"] = regime_thread

        self.logger.info("Regime Analyst started successfully")

    def get_realtime_vix(self) -> float:
        """
        Retrieve latest India VIX value from DataStreamer if active.
        
        Returns:
            Latest VIX (float)
        """
        if self.data_streamer and hasattr(self.data_streamer, 'current_vix'):
            if self.data_streamer.current_vix > 0:
                self.india_vix = self.data_streamer.current_vix
        return self.india_vix

    def _start_technical_sniper(self) -> None:
        """
        Initialize Technical Sniper agent (signal generation).

        Runs on every 15-minute candle close during trading hours.
        """
        self.logger.info("Initializing Technical Sniper agent...")

        self.technical_sniper = TechnicalSniper(config_path="./config/thresholds.json")

        self.logger.info("Technical Sniper initialized successfully")

    def _check_eod_synthesis(self) -> None:
        """Run at 3:30 PM after market close."""
        now = datetime.now()
        
        if now.hour == 15 and now.minute == 30:
            if not hasattr(self, '_synthesis_run_today') or \
               self._synthesis_run_today != now.date():
                
                self.logger.info("Running EOD learning synthesis...")
                try:
                    from agents.learning_synthesizer import LearningSynthesizer
                    synthesizer = LearningSynthesizer()
                    learnings = synthesizer.run_eod_synthesis()
                    
                    if learnings:
                        self.logger.info(
                            f"Today's learning: {learnings.get('day_summary', '')}"
                        )
                        # Log tomorrow's watch point
                        watch = learnings.get('tomorrow_watch', '')
                        if watch:
                            self.logger.info(f"Tomorrow watch: {watch}")
                    
                    self._synthesis_run_today = now.date()
                    
                except Exception as e:
                    self.logger.error(f"EOD synthesis failed: {e}")

    def _main_loop(self) -> None:
        """
        Main signal processing loop.

        Runs every 15-minute candle close (9:15 AM - 3:15 PM IST).
        """
        self.logger.info("Entering main signal processing loop...")

        last_candle_time = None

        while not self.shutdown_event.is_set():
            try:
                now = datetime.now()
                # Round down to current 15-min boundary
                candle_minute = (now.minute // 15) * 15
                candle_time = now.replace(minute=candle_minute, second=0, microsecond=0)

                # Check trading hours (9:15 AM - 3:15 PM)
                current_time = now.time()
                market_open = dt_time(9, 15)
                market_close = dt_time(15, 15)

                if candle_time != last_candle_time and now.second >= 2:
                    # 2-second buffer after candle close for data to settle
                    last_candle_time = candle_time
                    if market_open <= current_time <= market_close:
                        self._process_candle_close()
                    else:
                        self.logger.debug("Outside trading hours", context={
                            "current_time": now.strftime("%H:%M:%S")
                        })
                
                # Run the daily learning synthesizer check
                self._check_eod_synthesis()

                # Sleep for 1 second before next check
                time.sleep(1)

            except KeyboardInterrupt:
                self.logger.info("Keyboard interrupt received - shutting down...")
                self.shutdown()
                break

            except Exception as e:
                self.logger.error(f"Error in main loop: {e}")
                time.sleep(5)  # Wait before retrying

    def _process_candle_close(self) -> None:
        """
        Process 15-minute candle close.

        Steps:
        1. Generate signal via Technical Sniper
        2. Check risk gates via Risk Manager
        3. Place order via Order Manager (if signal valid)
        4. Update positions and P&L
        """
        self.logger.debug("Processing candle close...")

        if not self.technical_sniper:
            return

        # Get current capital for lot sizing
        today = datetime.now().date()
        capital_data = self.db.get_daily_capital(today)
        current_capital = capital_data['current_capital'] if capital_data else 100000.0

        # Generate signals for all instruments
        signals = self.technical_sniper.generate_signals(
            india_vix=self.get_realtime_vix(),
            current_capital=current_capital
        )

        for signal in signals:
            self.logger.info(f"Signal generated for {signal['symbol']}!", context=signal)

            # Pass to Risk Manager for validation
            if HAS_RISK_MANAGER:
                # Need atm_iv for IV Crush Shield, default to None if not available
                validation = self.risk_manager.validate_signal(
                    symbol=signal['symbol'],
                    confidence_score=signal['confidence_score'],
                    regime_veto=False, # Risk manager handles regime check internally if needed, or already checked in Sniper
                    current_vix=self.get_realtime_vix(),
                    current_atm_iv=None  # Defaulting to None for now
                )

                if validation['approved']:
                    self.logger.info(f"Signal validated for {signal['symbol']} by RiskManager", context=validation)
                    
                    if HAS_ORDER_MANAGER:
                        # Fetch current SPOT LTP for entry reference from StrikeShifter
                        current_nifty_ltp = 0.0
                        try:
                            from agents.data_streamer import get_data_streamer
                            streamer = get_data_streamer()
                            if streamer and streamer.strike_shifter:
                                # New Multi-Index state structure
                                ss = streamer.strike_shifter
                                symbol = signal['symbol']
                                if symbol in ss.state and ss.state[symbol]['current_spot']:
                                    current_nifty_ltp = ss.state[symbol]['current_spot']
                        except Exception:
                            pass

                        self.order_manager.open_position(
                            symbol=signal['symbol'],
                            token=str(signal.get('token', '0')), 
                            direction=signal['direction'],
                            quantity=validation['quantity'],
                            current_ltp=current_nifty_ltp,
                            confidence_score=signal['confidence_score'],
                            regime=signal.get('regime', 'UNKNOWN'),
                            lot_size=validation['lot_size'],
                            ttl_seconds=validation['ttl'],
                            india_vix=self.get_realtime_vix()
                        )
                    else:
                        self.logger.info("Order Manager not available - signal not executed")
                else:
                    self.logger.info("Signal rejected by RiskManager", context=validation)
            else:
                self.logger.warning("Risk Manager not available - failing safe (blocking trade)")

    def startup(self) -> None:
        """
        Execute complete startup sequence.

        CRITICAL: Order matters for safety!
        """
        self.logger.info("=" * 70)
        self.logger.info("PROJECT ANTIGRAVITY - STARTING UP")
        self.logger.info("=" * 70)

        try:
            # Step 1: Validate environment
            self._validate_environment()

            # Step 2: Initialize databases
            self._initialize_databases()
            
            # Step 2.5: Initialize Order and Risk Managers
            if HAS_ORDER_MANAGER:
                from core.websocket_client import login_and_get_feed_token
                api_key = os.getenv("ANGEL_API_KEY")
                client_id = os.getenv("ANGEL_CLIENT_ID")
                password = os.getenv("ANGEL_PASSWORD")
                totp_secret = os.getenv("ANGEL_TOTP_SECRET")

                from core.order_manager import get_order_manager
                # In paper trading, we might not strictly need proper auth, but try login
                try:
                    self.smart_api, self.feed_token = login_and_get_feed_token(api_key, client_id, password, totp_secret)
                    self.order_manager = get_order_manager(self.smart_api)
                except Exception as e:
                    self.logger.warning(f"Failed to authenticate for OrderManager: {e}. Defaulting to None if required.")
                    if self.is_paper_trading:
                        self.order_manager = get_order_manager(None) # Mock logic
                    
            if HAS_RISK_MANAGER:
                from core.risk_manager import get_risk_manager
                self.risk_manager = get_risk_manager()

            # Step 3: Start Watchdog (MUST BE FIRST)
            self._start_watchdog()

            # Step 4: Run Pre-Market Agent (if 9:00 AM)
            self._run_pre_market_agent()

            # Step 5: Start Data Streamer
            self._start_data_streamer()

            # Step 6: Start Regime Analyst
            self._start_regime_analyst()

            # Step 7: Initialize Technical Sniper
            self._start_technical_sniper()

            self.logger.info("=" * 70)
            self.logger.info("STARTUP COMPLETE - SYSTEM OPERATIONAL")
            self.logger.info("=" * 70)

            # Step 8: Enter main loop
            self._main_loop()

        except Exception as e:
            self.logger.critical(f"STARTUP FAILED: {e}")
            self.shutdown()
            sys.exit(1)

    def shutdown(self) -> None:
        """
        Graceful shutdown sequence.

        Steps:
        1. Set shutdown event (stops all loops)
        2. Close all open positions (if any)
        3. Wait for threads to complete
        4. Sync data to Supabase
        5. Close database connections
        """
        self.logger.info("=" * 70)
        self.logger.info("INITIATING GRACEFUL SHUTDOWN")
        self.logger.info("=" * 70)

        # Signal all threads to stop
        self.shutdown_event.set()

        # Close open positions
        if self.order_manager:
            try:
                open_pos = self.db.get_open_positions()
                for pos in open_pos:
                    self.logger.info(f"Closing position {pos['id']} during shutdown.")
                    last_ltp = self.db.get_last_ltp(pos['symbol'])
                    if last_ltp and last_ltp > 0:
                        self.order_manager.close_position(
                            position_id=pos['id'],
                            current_ltp=last_ltp,
                            exit_reason="SYSTEM_SHUTDOWN"
                        )
                    else:
                        self.logger.critical(
                            f"Cannot close position {pos['id']} — no LTP available. "
                            f"MANUAL INTERVENTION REQUIRED."
                        )
            except Exception as e:
                self.logger.error(f"Error closing positions on shutdown: {e}")

        # Stop watchdog if running
        if self.watchdog and hasattr(self.watchdog, 'stop'):
            self.watchdog.stop()

        # Wait for threads to complete (max 10 seconds each)
        for name, thread in self.threads.items():
            self.logger.info(f"Waiting for {name} to stop...")
            thread.join(timeout=10)
            if thread.is_alive():
                self.logger.warning(f"{name} did not stop gracefully")

        # Close database connections
        self.logger.info("Closing database connections...")
        self.db.close()

        self.logger.info("=" * 70)
        self.logger.info("SHUTDOWN COMPLETE")
        self.logger.info("=" * 70)


def signal_handler(sig, frame):
    """Handle CTRL+C gracefully."""
    print("\n🛑 Shutdown signal received (CTRL+C)")
    sys.exit(0)


if __name__ == "__main__":
    # Register signal handler for CTRL+C
    signal.signal(signal.SIGINT, signal_handler)

    # ASCII art banner
    print("""
    ╔═══════════════════════════════════════════════════════════════╗
    ║                                                               ║
    ║              PROJECT ANTIGRAVITY v3.0                         ║
    ║         AI-Powered Nifty Options Trading System               ║
    ║                                                               ║
    ║  Powered by: Claude Sonnet 4.6 | Angel One | DuckDB          ║
    ║                                                               ║
    ╚═══════════════════════════════════════════════════════════════╝
    """)

    # Check paper trading mode
    is_paper = os.getenv("PAPER_TRADE", "true").lower() == "true"

    if is_paper:
        print("    📄 MODE: PAPER TRADING (No real money)")
    else:
        print("    💰 MODE: LIVE TRADING (Real money at risk!)")
        print("\n    ⚠️  WARNING: This is live trading with real money.")
        print("    ⚠️  Ensure you have:")
        print("        • Tested in paper mode for 2+ weeks")
        print("        • Reviewed all trades manually")
        print("        • Sufficient capital for ₹1,000 daily loss limit")

        confirmation = input("\n    Type 'START LIVE TRADING' to proceed: ")
        if confirmation != "START LIVE TRADING":
            print("    ❌ Live trading cancelled.")
            sys.exit(0)

    print("\n    🚀 Initializing system...\n")

    # Create and start orchestrator
    orchestrator = AntigravityOrchestrator()
    orchestrator.startup()
