#!/usr/bin/env python3
"""
Pure pyjacuzzi MQTT Bridge
Uses pyjacuzzi EXACTLY like the terminal UI does - nothing more, nothing less.
"""

import asyncio
import json
import logging
import os
import signal
import socket
import sys
import threading
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

# Import pyjacuzzi
sys.path.insert(0, '/app')
import jacuzzi

# Configuration
JACUZZI_IP = os.getenv('JACUZZI_IP', '192.168.1.100')
JACUZZI_PORT = int(os.getenv('JACUZZI_PORT', '4257'))
MQTT_BROKER = os.getenv('MQTT_BROKER', 'localhost')
MQTT_PORT = int(os.getenv('MQTT_PORT', '1883'))
MQTT_USERNAME = os.getenv('MQTT_USERNAME', '')
MQTT_PASSWORD = os.getenv('MQTT_PASSWORD', '')
MQTT_BASE_TOPIC = os.getenv('MQTT_BASE_TOPIC', 'jacuzzi')
LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')

# Auto-reconnect configuration
READFAIL_RESTART_ENABLE = os.getenv('READFAIL_RESTART_ENABLE', '1') == '1'
READFAIL_RESTART_COUNT = int(os.getenv('READFAIL_RESTART_COUNT', '2'))
READFAIL_WINDOW_S = int(os.getenv('READFAIL_WINDOW_S', '4'))

# Stale data handling, both measured from the last message actually received
# from the tub (spa.lastupd is not usable: pyjacuzzi bumps it on every poll).
OFFLINE_AFTER_S = int(os.getenv('OFFLINE_AFTER_S', '60'))        # mark entities unavailable
HOLD_COMMAND_S = int(os.getenv('HOLD_COMMAND_S', '60'))          # keep a command this long while the tub is away
STATUS_FRESH_S = 3  # the tub sends its status several times a second while connected
# The ProLink module restarts on a fixed schedule, WiFi or cloud make no difference
MODULE_RESTART_PERIOD_S = float(os.getenv('MODULE_RESTART_PERIOD_S', '908.87'))
NO_DATA_TIMEOUT_S = int(os.getenv('NO_DATA_TIMEOUT_S', '180'))   # exit so Docker restarts us
# Highest target temperature offered and sent. 104 is the normal top; J-300 panels
# unlock 105-106 (hold + and Jets 1), and the tub reports those targets once unlocked.
MAX_TEMP_F = int(os.getenv('MAX_TEMP_F', '106'))
# Touched while tub data is fresh; the Docker health check reads its age
HEALTH_FILE = os.getenv('HEALTH_FILE', '/tmp/bridge_healthy')
HEALTH_TOUCH_S = 10
AVAILABILITY_TOPIC = f"{MQTT_BASE_TOPIC}/availability"

# Optional debug/tap ports (plain text + JSON)
ENABLE_TAP_8889 = os.getenv('ENABLE_TAP_8889', '0') == '1'
ENABLE_RXONLY_8890 = os.getenv('ENABLE_RXONLY_8890', '0') == '1'
ENABLE_JSON_8891 = os.getenv('ENABLE_JSON_8891', '0') == '1'
TAP_PORT_8889 = int(os.getenv('TAP_PORT_8889', '8889'))
TAP_PORT_8890 = int(os.getenv('TAP_PORT_8890', '8890'))
TAP_PORT_8891 = int(os.getenv('TAP_PORT_8891', '8891'))

# Setup logging
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Primary filter cycles per day the tub accepts (per the Jacuzzi manual)
FILTER1_FREQUENCIES = (1, 2, 3, 4, 8)

# Brightness the tub itself uses when a color is picked while the light is off
DEFAULT_BRIGHTNESS = 60

# Secondary filter cycle modes, named as in the ProLink app
FILTER2_MODES = {0: "Holiday", 1: "Light", 2: "Heavy"}


class TapServer:
    """
    Tiny TCP broadcast server:
      - Accept multiple clients
      - push(line) sends to all clients
    """
    def __init__(self, port: int, name: str):
        self.port = port
        self.name = name
        self._sock = None
        self._clients = set()
        self._lock = threading.Lock()
        self._thread = None
        self._running = False

    def start(self):
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        logger.info(f"🔌 TapServer {self.name} listening on 0.0.0.0:{self.port}")

    def stop(self):
        self._running = False
        try:
            if self._sock:
                self._sock.close()
        except Exception:
            pass
        with self._lock:
            for c in list(self._clients):
                try:
                    c.close()
                except Exception:
                    pass
            self._clients.clear()

    def push(self, line: str):
        if not self._running:
            return
        data = (line.rstrip("\n") + "\n").encode("utf-8", errors="replace")
        dead = []
        with self._lock:
            for c in self._clients:
                try:
                    c.sendall(data)
                except Exception:
                    dead.append(c)
            for c in dead:
                try:
                    c.close()
                except Exception:
                    pass
                self._clients.discard(c)

    def _run(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("0.0.0.0", self.port))
        s.listen(8)
        s.settimeout(1.0)
        self._sock = s
        while self._running:
            try:
                conn, addr = s.accept()
            except socket.timeout:
                continue
            except Exception:
                break
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            with self._lock:
                self._clients.add(conn)
            try:
                conn.sendall(f"# connected to {self.name} on {self.port}\n".encode())
            except Exception:
                pass


class ReadFailHandler(logging.Handler):
    """Custom log handler to track 'Spa read failed' errors"""
    def __init__(self, bridge):
        super().__init__()
        self.bridge = bridge
    
    def emit(self, record):
        if "Spa read failed" in record.getMessage():
            self.bridge.on_read_fail()


class RestartSchedule:
    """Works out when the ProLink module will restart next.

    Two dropouts a whole number of periods apart are taken as restarts, so a WiFi
    problem at a random moment does not move the schedule.
    """
    TOLERANCE_S = 8
    MAX_CYCLES = 8  # further apart than this, the rounding error gets too large
    MAX_MISSES = 2  # the module lost power or the schedule was wrong

    def __init__(self, period_s):
        self.period_s = period_s
        self.drops = []  # recent dropout times
        self.next_at = None  # None = not known
        self.misses = 0

    def add_drop(self, at):
        """The tub went silent at this time"""
        for earlier in self.drops + ([self.next_at - self.period_s] if self.next_at else []):
            cycles = round((at - earlier) / self.period_s)
            if (1 <= cycles <= self.MAX_CYCLES
                    and abs(at - earlier - cycles * self.period_s) <= self.TOLERANCE_S):
                self.next_at = at + self.period_s
                self.misses = 0
                break
        self.drops = (self.drops + [at])[-10:]

    def update(self, now, tub_is_back):
        """Move on to the next restart if the expected one did not happen"""
        while self.next_at and now > self.next_at + self.TOLERANCE_S + STATUS_FRESH_S:
            self.next_at += self.period_s
            if tub_is_back:
                self.misses += 1
            if self.misses > self.MAX_MISSES:
                self.next_at = None
                self.misses = 0

    def restore(self, next_at, now):
        """Continue from the time saved before the bridge was restarted"""
        if self.next_at is None and abs(now - next_at) < 12 * 3600:
            while next_at < now:
                next_at += self.period_s
            self.next_at = next_at


class PureJacuzziMQTTBridge:
    """
    Pure pyjacuzzi bridge - uses spa object EXACTLY like terminal UI:
    1. Create spa = jacuzzi.JacuzziSpaWifi(host)
    2. Run spa.check_connection_status() 
    3. Run spa.listen()
    4. Read spa attributes when they change
    """
    
    def __init__(self):
        self.spa = None
        self.mqtt = None
        self.running = False
        self.loop = None
        
        # Read fail tracking for auto-restart
        self.read_fail_times = []  # List of timestamps when read fails occurred
        self.restart_count = None  # Will be loaded from retained MQTT message
        self.restart_count_loaded = False  # Track if we've loaded the persisted value
        self.command_lock = asyncio.Lock()  # One tub command at a time
        self.pending = {}  # topic -> (commanded value, time to trust the tub again)
        self.last_message_time = 0  # Track last time we received a message
        self.last_status_time = 0  # Same, for status messages only
        self.newest_command = {}  # command -> number of the newest one received
        self.available = None  # Last availability published (None = not yet)
        self.reconnecting = None  # Last reconnecting state published (None = not yet)
        self.health_touched = 0  # When HEALTH_FILE was last written
        self.schedule = RestartSchedule(MODULE_RESTART_PERIOD_S)
        self.schedule_loaded = False  # Track if we've looked for the saved restart time
        self.last_drop_time = None  # Dropout already given to the schedule
        self.next_restart = None  # Last restart time published (None = not yet)
        
        # Optional tap servers
        self.tap_all = TapServer(TAP_PORT_8889, "tap8889 RX+TX") if ENABLE_TAP_8889 else None
        self.tap_rx = TapServer(TAP_PORT_8890, "tap8890 RX-only") if ENABLE_RXONLY_8890 else None
        self.tap_json = TapServer(TAP_PORT_8891, "tap8891 JSON") if ENABLE_JSON_8891 else None
        
        # TX capture (best-effort without patching jacuzzi.py)
        self._tx_buf = bytearray()
    
    async def _set_2state_pump(self, pump_num: int, desired_state: int):
        """Set a 2-state pump (OFF=0, ON=1) reliably.

        Why this exists:
        - pyjacuzzi's change_pump() computes how many "button presses" to send
          based on pump_array[pump] (max state) and pump_status[pump] (current).
        - On some Jacuzzi/ProLink setups, a 2-state pump reports ON as "2" even
          though the valid commanded ON state is "1" and pump_array[pump]==1.
          That makes change_pump() compute 0 iterations for ON->OFF, so nothing
          gets sent.

        Fix:
        - Normalize the *current* status into the valid range before calling
          change_pump(), by overwriting pump_status[pump].
        """

        # Guard rails.
        if desired_state not in (0, 1):
            raise ValueError(f"desired_state must be 0 or 1, got {desired_state}")

        # If pyjacuzzi hasn't populated arrays yet, fall back to direct call.
        if not hasattr(self.spa, "pump_array") or not hasattr(self.spa, "pump_status"):
            await self.spa.change_pump(pump_num, desired_state)
            return

        try:
            max_state = self.spa.pump_array[pump_num]
            cur_state = self.spa.pump_status[pump_num]
        except Exception:
            await self.spa.change_pump(pump_num, desired_state)
            return

        # Normalize weird reporting for 2-state pumps.
        # If it's a 2-state pump (max_state==1) and it reports ON as 2, treat that as 1.
        normalized_cur = cur_state
        if max_state == 1 and cur_state == 2:
            normalized_cur = 1
        # Also clamp any out-of-range values defensively.
        if normalized_cur > max_state:
            normalized_cur = max_state
        if normalized_cur < 0:
            normalized_cur = 0

        # If after normalization we're already at the desired state, do nothing.
        if normalized_cur == desired_state:
            logger.info(f"Pump {pump_num} already at state {desired_state} (normalized from {cur_state})")
            return

        # Override so change_pump() computes the correct number of presses. Do not
        # put the old value back afterwards: the tub reports the new state while
        # change_pump() is still waiting, and pyjacuzzi skips repeated messages, so
        # the old value would stick until something else in the status changes.
        self.spa.pump_status[pump_num] = normalized_cur
        await self.spa.change_pump(pump_num, desired_state)
    
    async def _set_filter1(self, command, value):
        """Change one primary filter setting. The tub takes all three at once, so
        the other two must be known first or they would be sent as zeros."""
        if command == "filter1_frequency" and value not in FILTER1_FREQUENCIES:
            logger.error(f"Ignoring filter1_frequency {value}: must be one of {FILTER1_FREQUENCIES}")
            return
        
        # Frequency is never 0 once the tub has reported its settings
        if not self.spa.filter1Freq:
            await self.spa.send_filter1_cycle_req()
            for _ in range(50):
                if self.spa.filter1Freq:
                    break
                await asyncio.sleep(0.1)
            else:
                logger.error(f"Ignoring {command}: the tub has not reported its filter settings")
                return
        
        start_hour, duration, freq = (self.spa.filter1StartHour,
                                      self.spa.filter1DurationHours, self.spa.filter1Freq)
        if command == "filter1_start_hour":
            start_hour = value
        elif command == "filter1_duration_hours":
            duration = value
        else:
            freq = value
        logger.info(f"Setting filter1 cycle: start={start_hour}, duration={duration}, freq={freq}")
        await self.spa.change_filter1_cycle(start_hour, duration, freq)
    
    def on_read_fail(self):
        """Called when a 'Spa read failed' error occurs"""
        if not READFAIL_RESTART_ENABLE:
            logger.warning("Read fail detected but monitoring is DISABLED")
            return
        
        if not self.running:
            logger.debug("Read fail during shutdown - ignoring")
            return  # Don't count failures during shutdown
        
        now = time.time()
        self.read_fail_times.append(now)
        
        # Remove old failures outside the window
        cutoff = now - READFAIL_WINDOW_S
        self.read_fail_times = [t for t in self.read_fail_times if t > cutoff]
        
        fail_count = len(self.read_fail_times)
        
        # Always log the count so we can see it's working
        logger.warning(f"⚠️  Read fail #{fail_count}/{READFAIL_RESTART_COUNT} in last {READFAIL_WINDOW_S}s")
        
        # Check if we've hit the threshold
        if fail_count >= READFAIL_RESTART_COUNT:
            logger.error(f"🔴 THRESHOLD REACHED: {fail_count} read fails in {READFAIL_WINDOW_S}s - triggering restart")
            self._count_restart()
            self.running = False
        
    def _expect(self, topic, value, hold_s=5):
        """Show a commanded value right away, and hold back any other status for
        hold_s while the tub catches up"""
        self.pending[topic] = (value, time.time() + hold_s)
        self.mqtt.publish(f"{MQTT_BASE_TOPIC}/{topic}", value)
    
    def _publish_tub_value(self, topic, value):
        """Publish a value the tub reported, unless a command is still taking effect"""
        if topic in self.pending:
            expected, deadline = self.pending[topic]
            if time.time() >= deadline:
                del self.pending[topic]
            elif value != expected:
                return
        self.mqtt.publish(f"{MQTT_BASE_TOPIC}/{topic}", value)
    
    async def _set_blend(self):
        """The tub has no blend command: raising the brightness from 0 starts blend
        (see jacuzziui.py in github.com/dhmsjs/pyjacuzzi)."""
        if self.spa.get_lightMode() == 0x80 and self.spa.get_lightBrightness() > 0:
            return
        level = self.spa.get_lightBrightness() or DEFAULT_BRIGHTNESS
        self._expect("light_mode", "Blend", hold_s=10)
        self._expect("light_brightness", str(level), hold_s=10)
        if self.spa.get_lightBrightness() > 0:
            await self.spa.change_brightness(0)
            for _ in range(30):  # the tub reports its light about once a second
                if self.spa.get_lightBrightness() == 0:
                    break
                await asyncio.sleep(0.1)
        await self.spa.change_brightness(level)
    
    def _count_restart(self):
        """Count an automatic restart and save it on the broker before we exit"""
        self.restart_count = (self.restart_count or 0) + 1
        if self.restart_count_loaded:
            self.mqtt.publish(f"{MQTT_BASE_TOPIC}/restart_count", self.restart_count, retain=True)
    
    def setup_mqtt(self):
        """Setup MQTT connection"""
        logger.info(f"Connecting to MQTT: {MQTT_BROKER}:{MQTT_PORT}")
        
        try:
            self.mqtt = mqtt.Client(
                client_id="jacuzzi-bridge",
                callback_api_version=mqtt.CallbackAPIVersion.VERSION2
            )
        except:
            self.mqtt = mqtt.Client(client_id="jacuzzi-bridge")
        
        if MQTT_USERNAME and MQTT_PASSWORD:
            self.mqtt.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
        
        # Broker marks the tub unavailable if this process dies
        self.mqtt.will_set(AVAILABILITY_TOPIC, "offline", retain=True)
        
        self.mqtt.on_connect = self.on_connect
        self.mqtt.on_message = self.on_message
        
        self.mqtt.connect(MQTT_BROKER, MQTT_PORT, 60)
        self.mqtt.loop_start()
        
    def on_connect(self, client, userdata, flags, rc, properties=None):
        """MQTT connected"""
        if isinstance(rc, int):
            code = rc
        else:
            code = rc.value if hasattr(rc, 'value') else rc
            
        if code == 0:
            logger.info("MQTT connected")
            
            # Subscribe to command topics
            result = client.subscribe(f"{MQTT_BASE_TOPIC}/+/set")
            logger.info(f"Subscribed to {MQTT_BASE_TOPIC}/+/set, result: {result}")
            
            # Subscribe to restart_count to load persisted value
            client.subscribe(f"{MQTT_BASE_TOPIC}/restart_count")
            logger.info(f"Subscribed to {MQTT_BASE_TOPIC}/restart_count to load persisted value")
            
            if not self.schedule_loaded:
                client.subscribe(f"{MQTT_BASE_TOPIC}/next_restart")
            
            self.send_discovery()
            self.next_restart = None
            self.available = None  # Republish: the broker may have sent our will
            self.reconnecting = None
        else:
            logger.error(f"MQTT connection failed: {code}")
    
    def on_message(self, client, userdata, msg):
        """Handle MQTT commands"""
        try:
            topic = msg.topic
            payload = msg.payload.decode('utf-8')
            
            logger.info(f"MQTT RX: topic={topic}, payload={payload}")
            
            # Load persisted restart_count on startup
            if topic == f"{MQTT_BASE_TOPIC}/restart_count" and not self.restart_count_loaded:
                try:
                    self.restart_count = int(payload)
                    self.restart_count_loaded = True
                    logger.info(f"✅ Loaded persisted restart_count: {self.restart_count}")
                except ValueError:
                    self.restart_count = 0
                    self.restart_count_loaded = True
                    logger.warning(f"Failed to parse restart_count, initializing to 0")
                return
            
            # Same for the next restart time of the ProLink module
            if topic == f"{MQTT_BASE_TOPIC}/next_restart":
                if not self.schedule_loaded:
                    self.schedule_loaded = True
                    if payload != "None":
                        self.schedule.restore(datetime.fromisoformat(payload).timestamp(), time.time())
                return
            
            # Extract command from topic
            parts = topic.split('/')
            if len(parts) >= 3 and parts[-1] == 'set':
                command = parts[-2]
                logger.info(f"Extracted command: {command}")
                
                # Schedule command on main loop
                if self.loop:
                    asyncio.run_coroutine_threadsafe(
                        self.send_command(command, payload),
                        self.loop
                    )
                else:
                    logger.error("No event loop available!")
            else:
                logger.warning(f"Topic doesn't match expected pattern: {topic}")
        except Exception as e:
            logger.error(f"Error handling message: {e}", exc_info=True)
    

    async def send_command(self, command, payload):
        """Run one command at a time, so each starts from the result of the last.

        The ProLink module restarts about every 15 minutes and is gone for 15 to 25
        seconds. A command sent in that gap is held until the tub is back.
        """
        # Not a tub command, so there is nothing to wait for
        if command == "restart_count_reset":
            await self._send_command(command, payload)
            return

        deadline = time.time() + HOLD_COMMAND_S
        number = self.newest_command[command] = self.newest_command.get(command, 0) + 1
        async with self.command_lock:
            while await self._tub_ready(command, number, deadline):
                sent_at = time.time()
                await self._send_command(command, payload)
                # Filter boost has no state to compare, so a repeat could undo it
                if command == "filter_boost" or await self._status_since(sent_at):
                    return
                # Repeating is safe for the rest: they set a value, or first compare
                # it with the new status that _tub_ready waits for
                logger.warning(f"Tub went away while sending {command}, trying again when it is back")

    def _status_is_fresh(self):
        """True while the tub is connected and sending its status"""
        return bool(self.spa and self.spa.connected
                    and time.time() - self.last_status_time <= STATUS_FRESH_S)

    async def _tub_ready(self, command, number, deadline):
        """Wait until the tub is sending its status. False means drop the command."""
        held = False
        while True:
            if held and number != self.newest_command[command]:
                logger.info(f"Dropping held {command}: a newer one replaced it")
                return False
            if time.time() > deadline:
                logger.warning(f"Dropping {command}: the tub was away for too long")
                return False
            if self._status_is_fresh():
                return True
            if not held:
                logger.warning(f"Tub is away, holding {command} for up to {HOLD_COMMAND_S}s")
                held = True
            await asyncio.sleep(0.1)

    async def _status_since(self, since):
        """True once a status message arrives after `since`, False if none does"""
        while time.time() - since <= STATUS_FRESH_S:
            if self.last_status_time > since:
                return True
            await asyncio.sleep(0.05)
        return False
    
    async def _send_command(self, command, payload):
        """Send command to spa - using pyjacuzzi's methods"""
        # Not a tub command, so it works while the tub is offline too
        if command == "restart_count_reset":
            logger.info("Resetting restart_count to 0")
            self.restart_count = 0
            self.restart_count_loaded = True
            self.mqtt.publish(f"{MQTT_BASE_TOPIC}/restart_count", 0, retain=True)
            return
        
        if not self.spa or not self.spa.connected:
            logger.warning(f"Spa not connected, ignoring {command}")
            return
        
        try:
            logger.info(f"Processing command: {command} = {payload}")
            
            # Use pyjacuzzi's send methods EXACTLY as terminal UI does
            if command == "target_temperature":
                temp = float(payload)
                logger.info(f"Sending temp change: {temp}")
                
                # Publish optimistic state immediately
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/set_temperature", str(int(temp)))
                
                await self.spa.send_temp_change(temp)
                
            elif command == "pump_1":
                state_map = {"OFF": 0, "ON": 1}
                if payload.upper() in state_map:
                    state = state_map[payload.upper()]
                    logger.info(f"Sending pump 1 command: {state}")
                    
                    # Publish optimistic state immediately to prevent UI flip-flop
                    state_text = "ON" if state == 1 else "OFF"
                    self._expect("pump_1", state_text)
                    
                    await self._set_2state_pump(1, state)
                else:
                    logger.error(f"Unknown pump_1 payload: {payload}")
                    
            elif command == "pump_2":
                state_map = {"OFF": 0, "ON": 1}
                if payload.upper() in state_map:
                    state = state_map[payload.upper()]
                    logger.info(f"Sending pump 2 command: {state}")
                    
                    # Publish optimistic state immediately to prevent UI flip-flop
                    state_text = "ON" if state == 1 else "OFF"
                    self._expect("pump_2", state_text)
                    
                    await self._set_2state_pump(2, state)
                else:
                    logger.error(f"Unknown pump_2 payload: {payload}")
            
            elif command == "light_mode":
                mode_map = {"Off": 0, "Blue": 2, "Green": 3, "Orange": 5, 
                           "Red": 6, "Violet": 7, "Aqua": 9, "Blend": 0x80}
                if payload in mode_map:
                    mode = mode_map[payload]
                    if mode == 0x80:
                        await self._set_blend()
                    elif mode == 0:
                        self._expect("light_mode", "Off")
                        self._expect("light_brightness", "0")
                        await self.spa.change_brightness(0)
                    else:
                        self._expect("light_mode", payload)
                        self.pending.pop("light_brightness", None)  # the tub picks it
                        await self.spa.change_light(mode)
            
            elif command == "light_brightness":
                level = int(payload)
                self._expect("light_brightness", str(level))
                if level == 0:
                    self._expect("light_mode", "Off")
                elif self.pending.get("light_mode", ("",))[0] == "Off":
                    del self.pending["light_mode"]  # this turns the light back on
                await self.spa.change_brightness(level)
            
            elif command == "set_time":
                # Format: HH:MM
                logger.info(f"Setting spa time to: {payload}")
                # pyjacuzzi silently ignores anything but a struct_time
                await self.spa.set_time(time.strptime(payload.strip(), "%H:%M"))
            
            elif command == "set_date":
                # Format: YYYY-MM-DD
                logger.info(f"Setting spa date to: {payload}")
                await self.spa.set_date(time.strptime(payload.strip(), "%Y-%m-%d"))
            
            elif command in ("filter1_start_hour", "filter1_duration_hours", "filter1_frequency"):
                await self._set_filter1(command, int(payload))
            
            elif command == "filter2_mode":
                if payload in FILTER2_MODES.values():
                    mode = next(k for k, v in FILTER2_MODES.items() if v == payload)
                    logger.info(f"Setting filter2 mode: {payload} ({mode})")
                    await self.spa.change_filter2_cycle(mode)
                else:
                    logger.error(f"Unknown filter2_mode: {payload}")
            
            elif command == "heat_mode":
                # Home Assistant select sends text payloads ("Eco", "Auto", "Day")
                # Internal numeric mapping from spa.get_heatmode(False): 0=Auto, 1=Eco, 2=Day
                mode_map = {"Auto": 0, "Eco": 1, "Day": 2}
                if payload in mode_map:
                    mode = mode_map[payload]
                else:
                    mode = int(payload)

                if mode not in (0, 1, 2):
                    logger.error(f"Unknown heat_mode: {payload}")
                    return

                logger.info(f"Setting heat_mode: {payload} ({mode})")
                # Send exactly what the ProLink app sends:
                # 7e 06 0a bf 1a <mode> <crc> 7e
                await self.spa.send_message(self.spa.channel, 0xBF, 0x1A, mode)

            elif command == "climate_mode":
                # Climate entity mode command (heat is the only mode)
                # For a hot tub, we always stay in "heat" mode
                # Just acknowledge the command by publishing back
                logger.info(f"Climate mode command: {payload} (hot tub always heating)")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/climate_mode", "heat")

            elif command == "filter_boost":
                # Filter boost command from ProLink app analysis:
                # Sends 0x17 0x0d which toggles on filtration pumps
                # Spa controller handles 20-minute timer and auto-off
                logger.info("Sending filter boost command (0x17 0x0d)")
                raw_cmd = bytes.fromhex("7e060abf170da37e")
                self.spa.writer.write(raw_cmd)
                await self.spa.writer.drain()
            
                
        except Exception as e:
            logger.error(f"Error sending command: {e}", exc_info=True)
    
    def send_discovery(self):
        """Send Home Assistant discovery messages"""
        logger.info("Sending discovery messages")
        
        base = f"homeassistant"
        device = {
            "identifiers": ["jacuzzi_spa"],
            "name": "Jacuzzi Hot Tub",
            "manufacturer": "Jacuzzi"
        }
        # Added to every entity that shows or controls the tub. The diagnostics
        # (last_seen, restart_count) stay readable while the tub is offline.
        avail = {"availability_topic": AVAILABILITY_TOPIC}
        
        # Temperature sensor
        self.mqtt.publish(
            f"{base}/sensor/jacuzzi_temp/config",
            json.dumps({
                "name": "Jacuzzi Temperature",
                "state_topic": f"{MQTT_BASE_TOPIC}/temperature",
                "unit_of_measurement": "°F",
                "device_class": "temperature",
                "unique_id": "jacuzzi_temp",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Target temperature
        self.mqtt.publish(
            f"{base}/number/jacuzzi_target/config",
            json.dumps({
                "name": "Jacuzzi Target Temperature",
                "state_topic": f"{MQTT_BASE_TOPIC}/target_temperature",
                "command_topic": f"{MQTT_BASE_TOPIC}/target_temperature/set",
                "min": 50,
                "max": MAX_TEMP_F,
                "unit_of_measurement": "°F",
                "unique_id": "jacuzzi_target",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Climate entity (thermostat-style control)
        self.mqtt.publish(
            f"{base}/climate/jacuzzi/config",
            json.dumps({
                "name": "Jacuzzi",
                "unique_id": "jacuzzi_climate",
                "modes": ["heat"],  # the tub has no off command
                "mode_state_topic": f"{MQTT_BASE_TOPIC}/climate_mode",
                "mode_command_topic": f"{MQTT_BASE_TOPIC}/climate_mode/set",
                "action_topic": f"{MQTT_BASE_TOPIC}/climate_action",
                "current_temperature_topic": f"{MQTT_BASE_TOPIC}/temperature",
                "temperature_command_topic": f"{MQTT_BASE_TOPIC}/target_temperature/set",
                "temperature_state_topic": f"{MQTT_BASE_TOPIC}/target_temperature",
                "temp_step": 1,
                "min_temp": 50,
                "max_temp": MAX_TEMP_F,
                "temperature_unit": "F",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Pump 1 (switch - both pumps are ON/OFF only)
        self.mqtt.publish(
            f"{base}/switch/jacuzzi_pump1/config",
            json.dumps({
                "name": "Jacuzzi Pump 1",
                "state_topic": f"{MQTT_BASE_TOPIC}/pump_1",
                "command_topic": f"{MQTT_BASE_TOPIC}/pump_1/set",
                "payload_on": "ON",
                "payload_off": "OFF",
                "unique_id": "jacuzzi_pump1",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Pump 2 (switch)
        self.mqtt.publish(
            f"{base}/switch/jacuzzi_pump2/config",
            json.dumps({
                "name": "Jacuzzi Pump 2",
                "state_topic": f"{MQTT_BASE_TOPIC}/pump_2",
                "command_topic": f"{MQTT_BASE_TOPIC}/pump_2/set",
                "payload_on": "ON",
                "payload_off": "OFF",
                "unique_id": "jacuzzi_pump2",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Filter Boost (button)
        self.mqtt.publish(
            f"{base}/button/jacuzzi_filter_boost/config",
            json.dumps({
                "name": "Jacuzzi Filter Boost",
                "command_topic": f"{MQTT_BASE_TOPIC}/filter_boost/set",
                "payload_press": "ON",
                "unique_id": "jacuzzi_filter_boost",
                "icon": "mdi:pump",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Light mode
        self.mqtt.publish(
            f"{base}/select/jacuzzi_light/config",
            json.dumps({
                "name": "Jacuzzi Light Mode",
                "state_topic": f"{MQTT_BASE_TOPIC}/light_mode",
                "command_topic": f"{MQTT_BASE_TOPIC}/light_mode/set",
                "options": ["Off", "Blue", "Green", "Orange", "Red", "Violet", "Aqua", "Blend"],
                "unique_id": "jacuzzi_light",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Light brightness
        self.mqtt.publish(
            f"{base}/number/jacuzzi_brightness/config",
            json.dumps({
                "name": "Jacuzzi Light Brightness",
                "state_topic": f"{MQTT_BASE_TOPIC}/light_brightness",
                "command_topic": f"{MQTT_BASE_TOPIC}/light_brightness/set",
                "min": 0,
                "max": 100,
                "unique_id": "jacuzzi_brightness",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Heat mode - Auto/Eco/Day (editable select)
        self.mqtt.publish(
            f"{base}/select/jacuzzi_heatmode/config",
            json.dumps({
                "name": "Jacuzzi Heat Mode",
                "state_topic": f"{MQTT_BASE_TOPIC}/heat_mode",
                "command_topic": f"{MQTT_BASE_TOPIC}/heat_mode/set",
                "options": ["Eco", "Auto", "Day"],
                "icon": "mdi:heat-wave",
                "unique_id": "jacuzzi_heatmode",
                "device": device,
                **avail
            }),
            retain=True
        )

# Heat state - Idle/Heating/Heat Waiting (read-only sensor)
        self.mqtt.publish(
            f"{base}/sensor/jacuzzi_heatstate/config",
            json.dumps({
                "name": "Jacuzzi Heat State",
                "state_topic": f"{MQTT_BASE_TOPIC}/heat_state",
                "icon": "mdi:radiator",
                "unique_id": "jacuzzi_heatstate",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Heater On (binary sensor - read only)
        self.mqtt.publish(
            f"{base}/binary_sensor/jacuzzi_heater/config",
            json.dumps({
                "name": "Jacuzzi Heater On",
                "state_topic": f"{MQTT_BASE_TOPIC}/heater_on",
                "payload_on": "ON",
                "payload_off": "OFF",
                "device_class": "heat",
                "unique_id": "jacuzzi_heater",
                "icon": "mdi:fire",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Circulation Pump (binary sensor - read only)
        self.mqtt.publish(
            f"{base}/binary_sensor/jacuzzi_circ_pump/config",
            json.dumps({
                "name": "Jacuzzi Circulation Pump",
                "state_topic": f"{MQTT_BASE_TOPIC}/circulation_pump",
                "payload_on": "ON",
                "payload_off": "OFF",
                "device_class": "running",
                "unique_id": "jacuzzi_circ_pump",
                "icon": "mdi:pump",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # UV Bulb (binary sensor - read only)
        self.mqtt.publish(
            f"{base}/binary_sensor/jacuzzi_uv/config",
            json.dumps({
                "name": "Jacuzzi UV Lamp",
                "state_topic": f"{MQTT_BASE_TOPIC}/uv_lamp",
                "payload_on": "ON",
                "payload_off": "OFF",
                "device_class": "running",
                "unique_id": "jacuzzi_uv",
                "icon": "mdi:lightbulb-cfl",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Spa Time (sensor - read only)
        self.mqtt.publish(
            f"{base}/sensor/jacuzzi_spa_time/config",
            json.dumps({
                "name": "Jacuzzi Spa Time",
                "state_topic": f"{MQTT_BASE_TOPIC}/spa_time",
                "unique_id": "jacuzzi_spa_time",
                "icon": "mdi:clock-outline",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Spa Date (sensor - read only)
        self.mqtt.publish(
            f"{base}/sensor/jacuzzi_spa_date/config",
            json.dumps({
                "name": "Jacuzzi Spa Date",
                "state_topic": f"{MQTT_BASE_TOPIC}/spa_date",
                "unique_id": "jacuzzi_spa_date",
                "icon": "mdi:calendar",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Set Spa Time (text input)
        self.mqtt.publish(
            f"{base}/text/jacuzzi_set_time/config",
            json.dumps({
                "name": "Jacuzzi Set Spa Time (HH:MM)",
                "state_topic": f"{MQTT_BASE_TOPIC}/spa_time",
                "command_topic": f"{MQTT_BASE_TOPIC}/set_time/set",
                "unique_id": "jacuzzi_set_time",
                "icon": "mdi:clock-edit-outline",
                "pattern": "^([0-1]?[0-9]|2[0-3]):[0-5][0-9]$",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Set Spa Date (text input)
        self.mqtt.publish(
            f"{base}/text/jacuzzi_set_date/config",
            json.dumps({
                "name": "Jacuzzi Set Spa Date (YYYY-MM-DD)",
                "state_topic": f"{MQTT_BASE_TOPIC}/spa_date",
                "command_topic": f"{MQTT_BASE_TOPIC}/set_date/set",
                "unique_id": "jacuzzi_set_date",
                "icon": "mdi:calendar-edit",
                "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Filter Cycle 1 - Start Hour
        self.mqtt.publish(
            f"{base}/number/jacuzzi_filter1_start/config",
            json.dumps({
                "name": "Jacuzzi Filter Cycle 1 Start Hour",
                "state_topic": f"{MQTT_BASE_TOPIC}/filter1_start_hour",
                "command_topic": f"{MQTT_BASE_TOPIC}/filter1_start_hour/set",
                "min": 0,
                "max": 23,
                "step": 1,
                "mode": "box",
                "unique_id": "jacuzzi_filter1_start",
                "icon": "mdi:clock-start",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Filter Cycle 1 - Duration
        self.mqtt.publish(
            f"{base}/number/jacuzzi_filter1_duration/config",
            json.dumps({
                "name": "Jacuzzi Filter Cycle 1 Duration (hrs)",
                "state_topic": f"{MQTT_BASE_TOPIC}/filter1_duration_hours",
                "command_topic": f"{MQTT_BASE_TOPIC}/filter1_duration_hours/set",
                "min": 0,
                "max": 24,
                "step": 1,
                "mode": "box",
                "unique_id": "jacuzzi_filter1_duration",
                "icon": "mdi:timer-outline",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Filter Cycle 1 - Frequency
        self.mqtt.publish(
            f"{base}/number/jacuzzi_filter1_freq/config",
            json.dumps({
                "name": "Jacuzzi Filter Cycle 1 Frequency (per day)",
                "state_topic": f"{MQTT_BASE_TOPIC}/filter1_frequency",
                "command_topic": f"{MQTT_BASE_TOPIC}/filter1_frequency/set",
                "min": 1,
                "max": 8,
                "step": 1,
                "mode": "box",
                "unique_id": "jacuzzi_filter1_freq",
                "icon": "mdi:repeat",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Filter Cycle 2 Mode
        self.mqtt.publish(
            f"{base}/select/jacuzzi_filter2_mode/config",
            json.dumps({
                "name": "Jacuzzi Cycle 2 Mode",
                "state_topic": f"{MQTT_BASE_TOPIC}/filter2_mode",
                "command_topic": f"{MQTT_BASE_TOPIC}/filter2_mode/set",
                "options": list(FILTER2_MODES.values()),
                "unique_id": "jacuzzi_filter2_mode",
                "icon": "mdi:filter-variant",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Diagnostic Sensors
        
        # Restart count (how many times connection has auto-restarted)
        self.mqtt.publish(
            f"{base}/sensor/jacuzzi_restart_count/config",
            json.dumps({
                "name": "Jacuzzi Restart Count",
                "state_topic": f"{MQTT_BASE_TOPIC}/restart_count",
                "unique_id": "jacuzzi_restart_count",
                "icon": "mdi:restart",
                "entity_category": "diagnostic",
                "device": device
            }),
            retain=True
        )
        
        # Reconnecting (on during the ProLink module's regular restarts)
        self.mqtt.publish(
            f"{base}/binary_sensor/jacuzzi_reconnecting/config",
            json.dumps({
                "name": "Jacuzzi Reconnecting",
                "state_topic": f"{MQTT_BASE_TOPIC}/reconnecting",
                "unique_id": "jacuzzi_reconnecting",
                "icon": "mdi:wifi-sync",
                "entity_category": "diagnostic",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # When the ProLink module is expected to restart
        self.mqtt.publish(
            f"{base}/sensor/jacuzzi_next_restart/config",
            json.dumps({
                "name": "Jacuzzi Next Restart",
                "state_topic": f"{MQTT_BASE_TOPIC}/next_restart",
                "device_class": "timestamp",
                "unique_id": "jacuzzi_next_restart",
                "icon": "mdi:timer-refresh-outline",
                "entity_category": "diagnostic",
                "device": device,
                **avail
            }),
            retain=True
        )
        
        # Last seen (seconds since last message received)
        self.mqtt.publish(
            f"{base}/sensor/jacuzzi_last_seen/config",
            json.dumps({
                "name": "Jacuzzi Last Seen",
                "state_topic": f"{MQTT_BASE_TOPIC}/last_seen",
                "unit_of_measurement": "s",
                "unique_id": "jacuzzi_last_seen",
                "icon": "mdi:clock-outline",
                "entity_category": "diagnostic",
                "device": device
            }),
            retain=True
        )
        
        # Reset restart count button
        self.mqtt.publish(
            f"{base}/button/jacuzzi_restart_count_reset/config",
            json.dumps({
                "name": "Jacuzzi Reset Restart Count",
                "command_topic": f"{MQTT_BASE_TOPIC}/restart_count_reset/set",
                "payload_press": "RESET",
                "unique_id": "jacuzzi_restart_count_reset",
                "icon": "mdi:restore",
                "entity_category": "diagnostic",
                "device": device
            }),
            retain=True
        )
        
        logger.info("Discovery complete")
    
    def publish_state(self):
        """Publish current spa state - reading attributes like terminal UI does"""
        if not self.spa:
            logger.debug("No spa object")
            return
        
        # Nothing received yet: the spa object only holds placeholder zeros
        if self.last_message_time == 0:
            return
        
        try:
            # Debug: Check spa state
            logger.info(f"Spa state: connected={self.spa.connected}, "
                       f"config_loaded={self.spa.config_loaded}, "
                       f"lastupd={self.spa.lastupd}, "
                       f"curtemp={self.spa.curtemp}, "
                       f"settemp={self.spa.settemp if hasattr(self.spa, 'settemp') else 'N/A'}")
            
            logger.info(f"curtemp type: {type(self.spa.curtemp)}, value: {self.spa.curtemp}, > 0: {self.spa.curtemp > 0 if self.spa.curtemp else 'N/A'}")
            
            # Read attributes EXACTLY like terminal UI does
            
            # Current temp
            if hasattr(self.spa, 'curtemp') and self.spa.curtemp is not None and self.spa.curtemp > 0:
                logger.info(f"Publishing temperature: {self.spa.curtemp}")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/temperature", str(self.spa.curtemp))
            
            # Target temp - using get_settemp() like terminal UI
            settemp = self.spa.get_settemp()
            if settemp is not None:
                logger.info(f"Publishing target_temperature: {settemp}")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/target_temperature", str(settemp))
            
            # Climate mode for climate entity (always "heat" for hot tub)
            # Hot tubs are always in heating mode when powered on
            self.mqtt.publish(f"{MQTT_BASE_TOPIC}/climate_mode", "heat")
            
            # Pump 1 - using get_pump() like terminal UI
            # Pump reports state 2 when ON, but we normalize to ON/OFF
            pump1 = self.spa.get_pump(1, False)  # False = return number not text
            pump1_text = "ON" if pump1 > 0 else "OFF"  # State 1 or 2 = ON
            logger.info(f"Publishing pump_1: {pump1_text}")
            self._publish_tub_value("pump_1", pump1_text)
            
            # Pump 2
            pump2 = self.spa.get_pump(2, False)
            pump2_text = "ON" if pump2 > 0 else "OFF"
            logger.info(f"Publishing pump_2: {pump2_text}")
            self._publish_tub_value("pump_2", pump2_text)
            
            # Light mode - using get_lightMode() like terminal UI
            light_mode_val = self.spa.get_lightMode()
            mode_names = {0: "Off", 2: "Blue", 3: "Green", 5: "Orange",
                         6: "Red", 7: "Violet", 9: "Aqua", 0x80: "Blend"}
            light_mode = mode_names.get(light_mode_val, "Off")
            logger.info(f"Publishing light_mode: {light_mode}")
            self._publish_tub_value("light_mode", light_mode)
            
            # Light brightness - using get_lightBrightness() like terminal UI
            brightness = self.spa.get_lightBrightness()
            logger.info(f"Publishing light_brightness: {brightness}")
            self._publish_tub_value("light_brightness", str(brightness))
            
            # Heat mode - show text labels (Auto/Eco/Day)
            heatmode = self.spa.get_heatmode(False)  # 0=Auto, 1=Eco, 2=Day
            heatmode_names = {0: "Auto", 1: "Eco", 2: "Day"}
            heatmode_text = heatmode_names.get(heatmode, f"Unknown ({heatmode})")
            logger.info(f"Publishing heat_mode: {heatmode_text} (value={heatmode})")
            self.mqtt.publish(f"{MQTT_BASE_TOPIC}/heat_mode", heatmode_text)
            
            # Heat state / heater_on - published in real-time from debug_process_message
            # using bit 1 of byte 14 (electrically verified correct method)
            # No longer publishing here to avoid overwriting with pyjacuzzi's potentially incorrect values
            
            # Circulation pump - direct attribute access
            # circ_pump_status: 1=ON, 0=OFF
            if hasattr(self.spa, 'circ_pump_status'):
                circ_pump_text = "ON" if self.spa.circ_pump_status > 0 else "OFF"
                logger.info(f"Publishing circulation_pump: {circ_pump_text} (value={self.spa.circ_pump_status})")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/circulation_pump", circ_pump_text)
            
            # UV lamp - direct attribute access  
            # isUVOn: >0=ON, 0=OFF
            if hasattr(self.spa, 'isUVOn'):
                uv_text = "ON" if self.spa.isUVOn > 0 else "OFF"
                logger.info(f"Publishing uv_lamp: {uv_text} (value={self.spa.isUVOn})")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/uv_lamp", uv_text)
            
            # Spa Time - use time_hour and time_minute attributes
            if hasattr(self.spa, 'time_hour') and hasattr(self.spa, 'time_minute'):
                hour = self.spa.time_hour
                minute = self.spa.time_minute
                spa_time = f"{hour:02d}:{minute:02d}"
                logger.info(f"Publishing spa_time: {spa_time}")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/spa_time", spa_time)
            
            # Spa Date - convert from M/D/YYYY to YYYY-MM-DD
            if hasattr(self.spa, 'get_month') and hasattr(self.spa, 'get_day') and hasattr(self.spa, 'get_year'):
                month = self.spa.get_month()
                day = self.spa.get_day()
                year = self.spa.get_year()
                # Format as YYYY-MM-DD for standard date format
                spa_date = f"{year:04d}-{month:02d}-{day:02d}"
                logger.info(f"Publishing spa_date: {spa_date} (from {month}/{day}/{year})")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/spa_date", spa_date)
            
            # Filter Cycle 1 settings
            if hasattr(self.spa, 'filter1StartHour'):
                logger.info(f"Publishing filter1_start_hour: {self.spa.filter1StartHour}")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/filter1_start_hour", str(self.spa.filter1StartHour))
            
            if hasattr(self.spa, 'filter1DurationHours'):
                logger.info(f"Publishing filter1_duration_hours: {self.spa.filter1DurationHours}")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/filter1_duration_hours", str(self.spa.filter1DurationHours))
            
            if hasattr(self.spa, 'filter1Freq'):
                logger.info(f"Publishing filter1_frequency: {self.spa.filter1Freq}")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/filter1_frequency", str(self.spa.filter1Freq))
            
            # Filter Cycle 2 mode
            if hasattr(self.spa, 'filter2Mode'):
                filter2_text = FILTER2_MODES.get(self.spa.filter2Mode, FILTER2_MODES[0])
                logger.info(f"Publishing filter2_mode: {filter2_text} (value={self.spa.filter2Mode})")
                self.mqtt.publish(f"{MQTT_BASE_TOPIC}/filter2_mode", filter2_text)
            
            logger.debug(f"State: {self.spa.curtemp}°F, Pump1: {pump1_text}, Light: {light_mode}, Heat: {heatmode}")
            
        except Exception as e:
            logger.error(f"Error publishing state: {e}", exc_info=True)
    
    def _tap_emit(self, direction: str, hex_str: str):
        """
        direction: "RX" or "TX"
        hex_str: lowercase hex of a single 7e..7e frame (no spaces)
        """
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        line = f"[{ts}] {direction}: {hex_str}"
        if self.tap_all:
            self.tap_all.push(line)
        if direction == "RX" and self.tap_rx:
            self.tap_rx.push(line)
        if self.tap_json:
            obj = {"ts": ts, "dir": direction, "hex": hex_str}
            self.tap_json.push(json.dumps(obj, separators=(",", ":")))
    
    def _split_frames_7e(self, blob: bytes):
        """Split a byte stream into 7e..7e framed packets, returning full frames."""
        self._tx_buf.extend(blob)
        frames = []
        while True:
            try:
                start = self._tx_buf.index(0x7E)
            except ValueError:
                self._tx_buf.clear()
                break
            if start > 0:
                del self._tx_buf[:start]
            try:
                end = self._tx_buf.index(0x7E, 1)
            except ValueError:
                break
            frame = bytes(self._tx_buf[:end+1])
            del self._tx_buf[:end+1]
            frames.append(frame)
        return frames
    
    def _try_hook_writer_for_tx(self):
        """Best-effort TX capture by wrapping spa.writer.write() once it exists."""
        try:
            w = getattr(self.spa, "writer", None)
            if not w:
                return False
            if getattr(w, "_tap_wrapped", False):
                return True
            orig_write = w.write
            bridge = self

            def write_wrapper(data):
                try:
                    for frame in bridge._split_frames_7e(data):
                        bridge._tap_emit("TX", frame.hex())
                except Exception:
                    pass
                return orig_write(data)

            w.write = write_wrapper
            w._tap_wrapped = True
            logger.info("✅ Hooked spa.writer.write() for TX tap (best-effort)")
            return True
        except Exception:
            return False
    
    def update_availability(self, data_age):
        """Publish online/offline when it changes, based on age of the last tub message"""
        online = self.last_message_time > 0 and data_age <= OFFLINE_AFTER_S
        if online and time.time() - self.health_touched >= HEALTH_TOUCH_S:
            self.health_touched = time.time()
            try:
                with open(HEALTH_FILE, 'w') as f:
                    f.write(str(int(self.health_touched)))
            except OSError as e:
                logger.warning(f"Could not write health file {HEALTH_FILE}: {e}")
        if online != self.available:
            self.available = online
            self.mqtt.publish(AVAILABILITY_TOPIC, "online" if online else "offline", retain=True)
            logger.warning(f"Tub data {'online' if online else 'offline'}")

    def update_reconnecting(self):
        """Publish ON while the tub is silent, which is when commands are held"""
        reconnecting = not self._status_is_fresh()
        if reconnecting != self.reconnecting:
            self.reconnecting = reconnecting
            self.mqtt.publish(f"{MQTT_BASE_TOPIC}/reconnecting", "ON" if reconnecting else "OFF", retain=True)

    def update_next_restart(self, started):
        """Publish when the ProLink module is expected to restart"""
        now = time.time()
        fresh = self._status_is_fresh()
        if not fresh and self.last_status_time and self.last_drop_time != self.last_status_time:
            self.last_drop_time = self.last_status_time
            self.schedule.add_drop(self.last_status_time)
        self.schedule.update(now, fresh)
        
        # Give the saved time a moment to arrive, or we would overwrite it
        if not self.schedule_loaded and now - started < 10:
            return
        self.schedule_loaded = True
        at = self.schedule.next_at
        value = datetime.fromtimestamp(at, timezone.utc).isoformat(timespec="seconds") if at else "None"
        if value != self.next_restart:
            self.next_restart = value
            self.mqtt.publish(f"{MQTT_BASE_TOPIC}/next_restart", value, retain=True)

    def publish_offline(self):
        """Mark the tub unavailable before a clean exit.

        The broker only sends our will when the connection is lost. A normal
        disconnect discards it, and Home Assistant keeps the last readings.
        """
        try:
            self.available = False
            self.mqtt.publish(AVAILABILITY_TOPIC, "offline", qos=1, retain=True).wait_for_publish(2)
        except Exception as e:
            logger.error(f"Could not publish offline: {e}")
    
    async def monitor_changes(self):
        """
        Monitor spa.lastupd for changes - EXACTLY like terminal UI does.
        Terminal UI checks at 10 Hz (every 100ms) and updates display when lastupd changes.
        
        Also publish periodically to show current state even if not changing.
        
        AUTO-RECONNECT: If no message arrives from the ProLink for NO_DATA_TIMEOUT_S, restart.
        """
        logger.info("Starting state monitor (10 Hz) with auto-reconnect")
        
        last_lastupd = 0
        last_light = None
        last_periodic_publish = 0
        check_count = 0
        started = time.time()
        
        while self.running:
            try:
                check_count += 1
                
                # Every 100 checks (10 seconds), log that we're alive
                if check_count % 100 == 0:
                    logger.info(f"Monitor alive: checks={check_count}, lastupd={self.spa.lastupd if self.spa else 'no spa'}")
                
                # Check if spa has new data (lastupd changed)
                if self.spa and self.spa.lastupd > 0:
                    # Light messages do not touch lastupd, so compare them separately.
                    # Once a command's hold time is over, publish what the tub really says.
                    light = (self.spa.get_lightMode(), self.spa.get_lightBrightness())
                    expired = any(time.time() >= d for _, d in self.pending.values())
                    if self.spa.lastupd != last_lastupd or light != last_light or expired:
                        logger.info(f"Spa updated: {self.spa.lastupd}")
                        self.publish_state()
                        last_lastupd = self.spa.lastupd
                        last_light = light
                
                # Check if running flag was cleared (by read fail handler or timeout)
                if not self.running:
                    logger.error("Restart triggered - shutting down monitor")
                    return True  # Signal restart needed
                
                # Watchdog: catches every way the tub data can stop, including a
                # crashed listener or a connection that stays open but silent
                data_age = time.time() - (self.last_message_time or started)
                self.update_reconnecting()
                self.update_next_restart(started)
                self.update_availability(data_age)
                if data_age > NO_DATA_TIMEOUT_S:
                    logger.error(f"No data from ProLink for {data_age:.0f}s - triggering restart")
                    self._count_restart()
                    self.running = False
                    return True
                
                # Also publish every 10 seconds regardless, so we can see what's happening
                now = time.time()
                if now - last_periodic_publish >= 10:
                    logger.info("Periodic state check...")
                    self.publish_state()
                    
                    # Publish last_seen (seconds since last message)
                    if self.last_message_time > 0:
                        seconds_since = int(now - self.last_message_time)
                        self.mqtt.publish(f"{MQTT_BASE_TOPIC}/last_seen", seconds_since, retain=True)
                    
                    # Publish restart_count, but not before the saved value had time to
                    # arrive: publishing 0 first would overwrite it on the broker
                    if not self.restart_count_loaded and now - started >= 10:
                        self.restart_count = self.restart_count or 0
                        self.restart_count_loaded = True
                    if self.restart_count_loaded:
                        self.mqtt.publish(f"{MQTT_BASE_TOPIC}/restart_count", self.restart_count, retain=True)
                    
                    last_periodic_publish = now
                
                # Check at 10 Hz like terminal UI
                await asyncio.sleep(0.1)
                
            except Exception as e:
                logger.error(f"Monitor error: {e}", exc_info=True)
    
    async def run(self):
        """
        Main run - setup EXACTLY like terminal UI:
        1. Create spa object
        2. Add spa.check_connection_status() coroutine
        3. Add spa.listen() coroutine
        4. That's it!
        """
        self.running = True
        self.loop = asyncio.get_event_loop()
        restart_requested = False
        
        try:
            # Start tap servers early
            if self.tap_all:
                self.tap_all.start()
            if self.tap_rx:
                self.tap_rx.start()
            if self.tap_json:
                self.tap_json.start()
            
            # Setup MQTT
            self.setup_mqtt()
            
            # Create spa object - EXACTLY like terminal UI line 973
            logger.info(f"Creating spa object: {JACUZZI_IP}:{JACUZZI_PORT}")
            self.spa = jacuzzi.JacuzziSpaWifi(JACUZZI_IP, JACUZZI_PORT)
            # pyjacuzzi refuses targets above its built-in 104 before sending them
            for rng in (0, 1):
                self.spa.tmax[rng] = [MAX_TEMP_F, self.spa.to_celsius(MAX_TEMP_F)]
            
            # Attach custom log handler to track read failures
            if READFAIL_RESTART_ENABLE:
                read_fail_handler = ReadFailHandler(self)
                balboa_logger = logging.getLogger('balboa')
                balboa_logger.addHandler(read_fail_handler)
                logger.info(f"Read fail auto-restart: {READFAIL_RESTART_COUNT} fails in {READFAIL_WINDOW_S}s window")
            
            # Hook into spa's message processing to log everything
            original_process_message = self.spa.process_message
            
            def debug_process_message(data):
                """Wrapper to log all messages being processed"""
                # Update last message timestamp
                self.last_message_time = time.time()
                
                # Try hook writer after we know we're getting traffic
                self._try_hook_writer_for_tx()
                
                if data and len(data) > 4:
                    hex_str = data.hex()
                    msg_type_byte = data[4]
                    if msg_type_byte in (0x16, 0xC4):
                        self.last_status_time = time.time()
                    
                    # Decode message type
                    msg_types = {
                        0x16: "PLNK_STATUS_UPDATE (Main status - temp, pumps, etc)",
                        0x27: "PLNK_FILTER_INFO_RESP (Filter cycle info)",
                        0x19: "PLNK_PANEL_REQ (Panel request)",
                        0x1C: "PLNK_SECONDARY_FILTER_RESP (Secondary filter)",
                        0x1B: "PLNK_PRIMARY_FILTER_RESP (Primary filter)",
                        0x1D: "PLNK_PUMP_STATE_RESP (Pump state)",
                        0x1E: "PLNK_SETUP_PARAMS_RESP (Setup parameters)",
                        0x23: "PLNK_LIGHTS_UPDATE (Light status)",
                        0x94: "MODULE_IDENTIFICATION (Spa model info)",
                        0x2E: "DEVICE_CONFIG (Device configuration)",
                        0x24: "SYSTEM_INFO (System information)",
                        0x25: "SETUP_PARAMS (Setup parameters)",
                        0xC4: "PLNK_C4_STATUS_UPDATE (Encrypted status)",
                        0xCA: "PLNK_CA_LIGHTS_UPDATE (Encrypted lights)",
                    }
                    
                    msg_name = msg_types.get(msg_type_byte, f"UNKNOWN_0x{msg_type_byte:02X}")
                    
                    # Log the hex and decoded type
                    logger.info(f"📨 RX: {hex_str}")
                    logger.info(f"   └─> {msg_name}")
                    
                    # Tap RX frame out (single 7e..7e frame)
                    self._tap_emit("RX", hex_str)
                    
                    # If it's a status update, decode some key fields
                    if msg_type_byte == 0x16 and len(data) >= 26:
                        # For Jacuzzi spas (ProLink protocol):
                        # Byte 12 = current temp (not byte 7 like Balboa)
                        # Byte 14 = set temp (not byte 25 like Balboa)
                        temp_raw = data[12]
                        settemp_raw = data[14]
                        temp = temp_raw if temp_raw != 255 else None
                        settemp = settemp_raw
                        
                        # Also show pump states (byte 15)
                        pump_byte = data[15]
                        pump1 = (pump_byte & 0x0C) >> 2  # Bits 3,2
                        pump2 = (pump_byte & 0x30) >> 4  # Bits 5,4
                        
                        # HEAT MODE INVESTIGATION - Byte 10 detailed breakdown
                        byte10 = data[10]
                        heatmode = (byte10 >> 4) & 0x03  # Bits 5,4
                        heatstate = byte10 & 0x03  # Bits 1,0
                        
                        logger.info(f"       Temp: {temp}°F, SetTemp: {settemp}°F, Pump1: {pump1}, Pump2: {pump2}")
                        logger.info(f"       🔥 BYTE 10: 0x{byte10:02X} = 0b{byte10:08b}")
                        logger.info(f"          HeatMode (bits 5,4): {heatmode} | HeatState (bits 1,0): {heatstate}")
                        
                        # HEATER STATUS - Check bit 0 of byte 16 (electrical verification)
                        # Bit 0 set (0x01) = Heater ON, Bit 0 clear = Heater OFF
                        if len(data) > 16:
                            byte16 = data[16]
                            heater_bit = byte16 & 0x01  # Extract bit 0
                            
                            raw_heater_on = "ON" if heater_bit == 1 else "OFF"
                            raw_heat_state = "Heating" if heater_bit == 1 else "Idle"
                            
                            # Climate action for climate entity (heating/idle)
                            climate_action = "heating" if heater_bit == 1 else "idle"
                            
                            logger.info(f"       🔥 BYTE 16: 0x{byte16:02X} = 0b{byte16:08b}")
                            logger.info(f"          Heater bit (bit 0): {heater_bit} -> heater_on={raw_heater_on}, heat_state={raw_heat_state}, climate_action={climate_action}")
                            
                            # Publish immediately to MQTT
                            try:
                                if self.mqtt:
                                    self.mqtt.publish(f"{MQTT_BASE_TOPIC}/heater_on", raw_heater_on)
                                    self.mqtt.publish(f"{MQTT_BASE_TOPIC}/heat_state", raw_heat_state)
                                    self.mqtt.publish(f"{MQTT_BASE_TOPIC}/climate_action", climate_action)
                            except Exception as e:
                                logger.debug(f"MQTT publish failed for heater status: {e}")
                
                # Call original method
                return original_process_message(data)
            
            self.spa.process_message = debug_process_message
            
            # Run spa coroutines - EXACTLY like terminal UI lines 985-986
            logger.info("Starting spa coroutines")
            connection_task = asyncio.create_task(self.spa.check_connection_status())
            listen_task = asyncio.create_task(self.spa.listen())
            monitor_task = asyncio.create_task(self.monitor_changes())
            
            logger.info("Bridge running - pure pyjacuzzi mode")
            
            # Wait for monitor to complete (either manual stop or timeout)
            restart_requested = await monitor_task
                
        except KeyboardInterrupt:
            logger.info("Shutting down (Ctrl+C)")
        except Exception as e:
            logger.error(f"Error: {e}", exc_info=True)
        finally:
            self.running = False
            logger.info("Cleaning up...")

            # First, so it is sent even if Docker cuts the cleanup short
            if self.mqtt:
                self.publish_offline()

            # Disconnect from spa
            if self.spa:
                try:
                    logger.info("Disconnecting from spa...")
                    await self.spa.disconnect()
                    await asyncio.sleep(1)  # Give it time to close socket
                    logger.info("Spa disconnected")
                except Exception as e:
                    logger.error(f"Error disconnecting spa: {e}")
            
            # Disconnect from MQTT
            if self.mqtt:
                self.mqtt.loop_stop()
                self.mqtt.disconnect()
            
            # Stop tap servers
            try:
                if self.tap_all:
                    self.tap_all.stop()
                if self.tap_rx:
                    self.tap_rx.stop()
                if self.tap_json:
                    self.tap_json.stop()
            except Exception:
                pass
            
            logger.info("Cleanup complete")
            
            # Exit with code 1 ONLY if auto-reconnect was triggered
            if restart_requested:
                logger.info("Triggering Docker restart...")
                import sys
                sys.exit(1)
    
    def signal_handler(self, sig, frame):
        logger.info("Signal received, stopping")
        self.running = False


async def main():
    logger.info("=" * 60)
    logger.info("Pure pyjacuzzi MQTT Bridge")
    logger.info(f"Spa: {JACUZZI_IP}:{JACUZZI_PORT}")
    logger.info(f"MQTT: {MQTT_BROKER}:{MQTT_PORT}")
    logger.info("Using pyjacuzzi EXACTLY like terminal UI")
    logger.info("=" * 60)
    
    bridge = PureJacuzziMQTTBridge()
    
    signal.signal(signal.SIGINT, bridge.signal_handler)
    signal.signal(signal.SIGTERM, bridge.signal_handler)
    
    await bridge.run()


if __name__ == "__main__":
    asyncio.run(main())
