#!/usr/bin/env python3
"""
Kick Gambling Chat Bot — Single File
=====================================
Modes:
  python kickbot.py            -> Worker / Solo bot (GUI)
  python kickbot.py --manager  -> Manager coordination server

Pipeline per cycle:
  1. Grab best of 3 frames (sharpness filter)
  2. Process 5s audio chunk -> Whisper transcription (local or OpenAI API)
  3. CALL 1  (Haiku + vision)  -> Extract verified screen facts
  4. State machine             -> Detect notable events
  5. StreamLog + StreamerProfile -> Session + cross-session memory per channel
  6. ChatAnalyzer              -> Energy, trending, reply candidates (zero API)
  7. Timing filter             -> Skip Call 2 if all contexts quiet
  8. CALL 2  (Sonnet, no img)  -> Synthesise visual + audio + chat -> comment
  9. Local validator           -> Zero-API checks
  10. Post via pyautogui

Requirements:
  pip install PyQt6 flask anthropic pillow mss pyautogui pyperclip requests websocket-client numpy sounddevice
  Optional local whisper:  pip install openai-whisper
  Optional OpenAI API:     pip install openai
"""

# =============================================================================
# IMPORTS
# =============================================================================

import sys, os, json, time, random, threading, base64, io, traceback, re
import argparse, uuid, socket, wave, tempfile
from pathlib import Path
from datetime import datetime, date
from collections import deque, Counter
from difflib import SequenceMatcher

missing = []
try:
    from PyQt6.QtWidgets import *
    from PyQt6.QtCore import *
    from PyQt6.QtGui import *
except ImportError:
    missing.append("PyQt6")

try: import requests
except ImportError: missing.append("requests")

try: import websocket
except ImportError: missing.append("websocket-client")

try: from anthropic import Anthropic
except ImportError: missing.append("anthropic")

try:
    from PIL import Image
    import mss
except ImportError:
    missing.append("Pillow mss")

try:
    import pyautogui
    import pyperclip
except ImportError:
    missing.append("pyautogui pyperclip")

try:
    from flask import Flask, request as flask_request, jsonify
except ImportError:
    missing.append("flask")

try:
    import numpy as np
    _NUMPY = True
except ImportError:
    _NUMPY = False

# Optional audio
try:
    import sounddevice as sd
    _SOUNDDEVICE = True
except ImportError:
    _SOUNDDEVICE = False

try:
    import whisper as _whisper_lib
    _WHISPER_LOCAL = True
except (ImportError, OSError, Exception):
    _WHISPER_LOCAL = False

try:
    import openai as _openai_lib
    _OPENAI = True
except (ImportError, OSError, Exception):
    _OPENAI = False

if missing:
    print(f"MISSING PACKAGES:\n  pip install {' '.join(missing)}")
    sys.exit(1)


# =============================================================================
# DIRECTORIES + CONFIG
# =============================================================================

BASE_DIR     = Path(__file__).parent
CONFIG_PATH  = BASE_DIR / "config.json"
LOGS_DIR     = BASE_DIR / "stream_logs";       LOGS_DIR.mkdir(exist_ok=True)
PROFILES_DIR = BASE_DIR / "streamer_profiles"; PROFILES_DIR.mkdir(exist_ok=True)

DEFAULT_CONFIG = {
    "mode":              "worker",
    "anthropic_api_key": "",
    "analyze_model":     "claude-haiku-4-5-20251001",
    "generate_model":    "claude-sonnet-4-20250514",
    "persona":           "",
    "kick_channel":      "",
    "monitor":           1,
    "interval":          12,
    "min_post_gap":      15,
    "aggressiveness":    5,
    "worker_id":         str(uuid.uuid4())[:8],
    "server_port":       8888,
    "server_password":   "changeme",
    "manager_url":       "",
    "manager_password":  "",
    "audio_enabled":     False,
    "audio_mode":        "local",
    "whisper_model":     "base",
    "openai_api_key":    "",
    "audio_device":      -1,
}

def load_config() -> dict:
    if CONFIG_PATH.exists():
        try:
            with open(CONFIG_PATH) as f:
                return {**DEFAULT_CONFIG, **json.load(f)}
        except:
            pass
    return dict(DEFAULT_CONFIG)

def save_config(cfg: dict):
    with open(CONFIG_PATH, "w") as f:
        json.dump(cfg, f, indent=2)


# =============================================================================
# PERSONAS
# =============================================================================

PERSONAS = {
    "hype_beast": {
        "name": "Hype Beast", "skip_chance": 0.15, "max_words": 8,
        "voice": "ALL CAPS frequently. Short explosive bursts. Very emotional.",
        "examples": ["LETS GOOOOO PogChamp", "NO WAY THAT HIT",
                     "HES ACTUALLY COOKED KEKW", "YOOO THE BONUS", "OMEGALUL DEAD AGAIN"],
    },
    "dead_inside": {
        "name": "Dead Inside", "skip_chance": 0.45, "max_words": 6,
        "voice": "Always lowercase. Max 6 words. Dry sarcasm only. Never excited.",
        "examples": ["classic dead spin", "rigged obviously",
                     "never lucky", "same as always", "shocking"],
    },
    "question_guy": {
        "name": "Question Guy", "skip_chance": 0.30, "max_words": 10,
        "voice": "Asks natural questions. Sounds genuinely curious. Conversational.",
        "examples": ["what game is this", "how much is he up",
                     "is this bonus good", "why did he switch games", "does this slot pay often"],
    },
    "gambler_brain": {
        "name": "Gambler Brain", "skip_chance": 0.40, "max_words": 12,
        "voice": "Knowledgeable but casual. Real gambling terminology.",
        "examples": ["fs incoming fr", "variance just ate him",
                     "multiplier gonna cap there", "low vol slot needs patience", "classic deadman feature"],
    },
    "meme_lord": {
        "name": "Meme Lord", "skip_chance": 0.20, "max_words": 4,
        "voice": "Mostly emotes. Rarely real words. Max 4 tokens.",
        "examples": ["KEKW", "Sadge", "COPIUM", "monkaS", "W"],
    },
    "whale_watcher": {
        "name": "Whale Watcher", "skip_chance": 0.35, "max_words": 12,
        "voice": "Always references money. Reacts to bet sizes and balance swings.",
        "examples": ["that's a $500 spin wtf", "bro is down bad tonight",
                     "how is he still going", "if that hits it's 50k", "the roi on this is brutal"],
    },
}
PERSONA_KEYS = list(PERSONAS.keys())

def assign_persona() -> str:
    return random.choice(PERSONA_KEYS)


# =============================================================================
# STREAMER PROFILE — persistent per-channel memory across sessions
# =============================================================================

class StreamerProfile:
    """
    Saves/loads per-channel data.  File: streamer_profiles/<channel>.json
    Tracks: favourite games, bet ranges, post-loss behaviour,
            win/loss streak records, biggest win/loss, last balance.
    """

    def __init__(self, channel: str):
        self.channel = channel.lower().strip()
        self._path   = PROFILES_DIR / f"{self.channel}.json"
        self._data   = self._empty()
        self._load()
        # Session-level accumulators (not saved mid-session)
        self._session_bets:             list = []
        self._session_post_loss:        list = []
        self._session_win_streak        = 0
        self._session_loss_streak       = 0
        self._session_max_win_streak    = 0
        self._session_max_loss_streak   = 0
        self._prev_balance              = None
        self._prev_bet                  = None

    def _empty(self) -> dict:
        return {
            "channel":          self.channel,
            "sessions_watched": 0,
            "total_cycles":     0,
            "games_time":       {},
            "bet_min":          None,
            "bet_max":          None,
            "bet_avg_samples":  [],
            "post_loss_actions":[],
            "max_win_streak":   0,
            "max_loss_streak":  0,
            "biggest_win":      0,
            "biggest_loss":     0,
            "last_balance":     None,
            "last_seen":        "",
        }

    def _load(self):
        if self._path.exists():
            try:
                with open(self._path) as f:
                    saved = json.load(f)
                self._data = {**self._empty(), **saved}
                print(f"[Profile] Loaded {self.channel} "
                      f"({self._data['sessions_watched']} sessions)")
            except Exception as e:
                print(f"[Profile] Load failed: {e}")

    def save(self):
        try:
            with open(self._path, "w") as f:
                json.dump(self._data, f, indent=2)
        except Exception as e:
            print(f"[Profile] Save failed: {e}")

    def update_cycle(self, facts: dict, notable: str):
        self._data["total_cycles"] += 1
        game = facts.get("game", "")
        if game and game != "unknown":
            self._data["games_time"][game] = self._data["games_time"].get(game, 0) + (12 / 60)

        bal = facts.get("balance") if facts.get("balance_readable") else None
        bet = facts.get("bet")     if facts.get("bet_readable")     else None

        if bet:
            self._session_bets.append(bet)
            if self._data["bet_min"] is None or bet < self._data["bet_min"]:
                self._data["bet_min"] = bet
            if self._data["bet_max"] is None or bet > self._data["bet_max"]:
                self._data["bet_max"] = bet

        if self._prev_balance is not None and bal is not None and self._prev_bet is not None:
            if bal < self._prev_balance:
                if notable and "switched game" in notable:
                    action = "switched"
                elif bet and bet > self._prev_bet * 1.1:
                    action = "raised"
                else:
                    action = "same"
                self._session_post_loss.append(action)

        if bal and self._prev_balance:
            d = bal - self._prev_balance
            if d > 0:
                self._session_win_streak  += 1
                self._session_loss_streak  = 0
                if d > self._data["biggest_win"]:
                    self._data["biggest_win"] = d
            elif d < 0:
                self._session_loss_streak += 1
                self._session_win_streak   = 0
                if abs(d) > self._data["biggest_loss"]:
                    self._data["biggest_loss"] = abs(d)
            self._session_max_win_streak  = max(self._session_max_win_streak,
                                                self._session_win_streak)
            self._session_max_loss_streak = max(self._session_max_loss_streak,
                                                self._session_loss_streak)

        if bal: self._data["last_balance"] = bal
        self._prev_balance = bal
        self._prev_bet     = bet

    def end_session(self):
        self._data["sessions_watched"] += 1
        self._data["last_seen"] = datetime.now().isoformat()
        if self._session_bets:
            all_s = self._data["bet_avg_samples"] + self._session_bets
            self._data["bet_avg_samples"] = all_s[-200:]
        if self._session_post_loss:
            all_a = self._data["post_loss_actions"] + self._session_post_loss
            self._data["post_loss_actions"] = all_a[-50:]
        if self._session_max_win_streak > self._data["max_win_streak"]:
            self._data["max_win_streak"] = self._session_max_win_streak
        if self._session_max_loss_streak > self._data["max_loss_streak"]:
            self._data["max_loss_streak"] = self._session_max_loss_streak
        self.save()

    def summary_for_prompt(self) -> str:
        d = self._data
        lines = []
        if d["sessions_watched"] > 0:
            lines.append(f"Sessions watched: {d['sessions_watched']}")
        if d["games_time"]:
            top = sorted(d["games_time"].items(), key=lambda x: x[1], reverse=True)[:3]
            lines.append("Favourite games: " + ", ".join(
                f"{g} ({m:.0f}min)" for g, m in top))
        if d["bet_avg_samples"]:
            avg = sum(d["bet_avg_samples"]) / len(d["bet_avg_samples"])
            lines.append(f"Typical bets: avg ${avg:.2f}, "
                         f"range ${d['bet_min']:.2f}-${d['bet_max']:.2f}")
        if len(d["post_loss_actions"]) >= 5:
            c = Counter(d["post_loss_actions"])
            dominant, cnt = c.most_common(1)[0]
            pct = int(cnt / len(d["post_loss_actions"]) * 100)
            behaviour = {
                "raised":   "tends to raise bets after losses",
                "same":     "usually keeps same bet after losses",
                "switched": "tends to switch games after losses",
            }.get(dominant, "")
            if behaviour:
                lines.append(f"Loss behaviour ({pct}%): {behaviour}")
        if d["max_win_streak"] > 2:
            lines.append(f"Longest win streak ever: {d['max_win_streak']}")
        if d["max_loss_streak"] > 3:
            lines.append(f"Longest loss streak ever: {d['max_loss_streak']}")
        if self._session_win_streak >= 3:
            lines.append(f"Currently on {self._session_win_streak}-win streak")
        if self._session_loss_streak >= 3:
            lines.append(f"Currently on {self._session_loss_streak}-loss streak")
        if d["biggest_win"] > 0:
            lines.append(f"Biggest win seen: +${d['biggest_win']:,.0f}")
        if d["biggest_loss"] > 0:
            lines.append(f"Biggest loss seen: -${d['biggest_loss']:,.0f}")
        if d["last_balance"]:
            lines.append(f"Last known balance: ${d['last_balance']:,.0f}")
        return "\n".join(lines) if lines else "No history for this streamer yet."


# =============================================================================
# AUDIO CAPTURE — system loopback, 5s chunks
# =============================================================================

class AudioCapture:
    """
    Continuously records system audio (loopback) in 5-second chunks.
    Stores chunks in a deque for the transcriber.
    """
    CHUNK_SECS  = 5
    SAMPLE_RATE = 16000
    CHANNELS    = 1

    def __init__(self, device_index=None):
        self.device_index = device_index
        self.chunk_queue  = deque(maxlen=10)
        self._running     = False
        self._thread      = None
        self.error        = ""

    def start(self) -> bool:
        if not _SOUNDDEVICE:
            self.error = "sounddevice not installed"
            return False
        try:
            self._running = True
            self._thread  = threading.Thread(target=self._record_loop, daemon=True)
            self._thread.start()
            return True
        except Exception as e:
            self.error = str(e)
            return False

    def stop(self):
        self._running = False

    def get_chunk(self):
        """Return oldest pending (pcm_bytes, sample_rate) or None."""
        if self.chunk_queue:
            return self.chunk_queue.popleft()
        return None

    def _record_loop(self):
        try:
            device        = self.device_index or self._find_loopback()
            chunk_samples = self.CHUNK_SECS * self.SAMPLE_RATE
            with sd.InputStream(device=device, channels=self.CHANNELS,
                                samplerate=self.SAMPLE_RATE, dtype="float32") as stream:
                print(f"[Audio] Recording from device: {device}")
                while self._running:
                    frames, _ = stream.read(chunk_samples)
                    pcm = (frames * 32767).astype(np.int16).tobytes()
                    self.chunk_queue.append((pcm, self.SAMPLE_RATE))
        except Exception as e:
            self.error = f"Audio capture failed: {e}"
            print(f"[Audio] {self.error}")

    def _find_loopback(self):
        try:
            for i, d in enumerate(sd.query_devices()):
                name = d.get("name", "").lower()
                if any(k in name for k in ("loopback", "stereo mix", "what u hear", "monitor")):
                    return i
        except:
            pass
        return None

    @staticmethod
    def list_devices() -> list:
        if not _SOUNDDEVICE:
            return []
        try:
            return [(i, d["name"]) for i, d in enumerate(sd.query_devices())]
        except:
            return []


# =============================================================================
# TRANSCRIBERS
# =============================================================================

class LocalWhisperTranscriber:
    def __init__(self, model_name: str = "base"):
        self.model_name = model_name
        self._model     = None
        self._lock      = threading.Lock()
        self.ready      = False
        self.error      = ""

    def load_async(self):
        threading.Thread(target=self._load, daemon=True).start()

    def _load(self):
        try:
            print(f"[Whisper] Loading '{self.model_name}'...")
            self._model = _whisper_lib.load_model(self.model_name)
            self.ready  = True
            print("[Whisper] Ready")
        except Exception as e:
            self.error = str(e)
            print(f"[Whisper] Load failed: {e}")

    def transcribe(self, pcm_bytes: bytes, sample_rate: int) -> str:
        if not self.ready:
            return ""
        with self._lock:
            try:
                with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as f:
                    tmp = f.name
                with wave.open(tmp, "wb") as wf:
                    wf.setnchannels(1); wf.setsampwidth(2); wf.setframerate(sample_rate)
                    wf.writeframes(pcm_bytes)
                result = self._model.transcribe(tmp, language="en", fp16=False)
                os.unlink(tmp)
                return result.get("text", "").strip()
            except Exception as e:
                print(f"[Whisper] Error: {e}")
                return ""


class OpenAIAPITranscriber:
    def __init__(self, api_key: str):
        self.ready = False
        self.error = ""
        if not _OPENAI:
            self.error = "openai package not installed"; return
        if not api_key:
            self.error = "No OpenAI API key"; return
        try:
            self._client = _openai_lib.OpenAI(api_key=api_key)
            self.ready   = True
        except Exception as e:
            self.error = str(e)

    def transcribe(self, pcm_bytes: bytes, sample_rate: int) -> str:
        if not self.ready:
            return ""
        try:
            with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as f:
                tmp = f.name
            with wave.open(tmp, "wb") as wf:
                wf.setnchannels(1); wf.setsampwidth(2); wf.setframerate(sample_rate)
                wf.writeframes(pcm_bytes)
            with open(tmp, "rb") as af:
                result = self._client.audio.transcriptions.create(
                    model="whisper-1", file=af, language="en")
            os.unlink(tmp)
            return result.text.strip()
        except Exception as e:
            print(f"[OpenAI Whisper] Error: {e}")
            return ""


# =============================================================================
# AUDIO LOG — rolling transcript history + analysis
# =============================================================================

class AudioLog:
    _WIN_SOUNDS  = {"bonus", "free spins", "big win", "jackpot", "multiplier",
                    "lets go", "yes", "wow", "oh my god", "no way"}
    _TILT_SOUNDS = {"what the", "come on", "are you serious", "rigged",
                    "dead", "oh no", "ugh", "unbelievable", "terrible"}

    def __init__(self, maxlen: int = 20):
        self._entries = deque(maxlen=maxlen)

    def append(self, transcript: str):
        if transcript.strip():
            self._entries.append((datetime.now().strftime("%H:%M:%S"), transcript.strip()))

    def recent_text(self, n: int = 5) -> str:
        entries = list(self._entries)[-n:]
        return " | ".join(f"[{ts}] {t}" for ts, t in entries) if entries else "(no audio)"

    def analyze(self) -> dict:
        recent   = list(self._entries)[-6:]
        all_text = " ".join(t.lower() for _, t in recent)
        win_hits  = sum(1 for w in self._WIN_SOUNDS  if w in all_text)
        tilt_hits = sum(1 for w in self._TILT_SOUNDS if w in all_text)
        if win_hits >= 2:     energy = "excited"
        elif tilt_hits >= 2:  energy = "tilted"
        elif len(recent) < 2: energy = "quiet"
        else:                 energy = "calm"
        keywords = [w for w in (self._WIN_SOUNDS | self._TILT_SOUNDS) if w in all_text]
        latest   = recent[-1][1] if recent else ""
        return {
            "energy":     energy,
            "keywords":   keywords[:5],
            "latest":     latest,
            "text_block": self.recent_text(5),
        }


# =============================================================================
# CHAT ANALYZER — pure Python, zero API cost
# =============================================================================

class ChatAnalyzer:
    _STOP = {"the","a","an","is","it","in","of","to","and","for","that","this",
             "he","his","be","at","by","we","so","if","was","are","i","me",
             "my","you","your","they","their","on","do","not"}

    def analyze(self, messages: list) -> dict:
        if not messages:
            return {"energy":"bored","trending":[],"reply_candidate":"",
                    "spam_word":"","msg_rate":0,"raw_count":0}
        now     = time.time()
        recent  = [m for m in messages if now - m["time"] < 120]
        rate    = len(recent) / 2.0  # msgs/min
        if rate >= 15:   energy = "hype"
        elif rate >= 5:  energy = "normal"
        elif rate >= 1:  energy = "quiet"
        else:            energy = "bored"
        last30  = messages[-30:]
        words   = []
        for m in last30:
            for w in re.findall(r"[a-zA-Z']+", m["text"].lower()):
                if len(w) > 2 and w not in self._STOP:
                    words.append(w)
        trending = [w for w, _ in Counter(words).most_common(5)]
        last10   = [m["text"].strip().lower() for m in messages[-10:]]
        spam_w   = ""
        spam_c   = Counter(last10)
        if spam_c:
            top, cnt = spam_c.most_common(1)[0]
            if cnt >= 3: spam_w = top
        reply = ""
        for m in reversed(messages[-15:]):
            t = m["text"].strip()
            if ("?" in t or (t.upper() == t and len(t) > 3)) and len(t) < 80:
                reply = f"{m['user']}: {t}"; break
        return {
            "energy":          energy,
            "trending":        trending,
            "reply_candidate": reply,
            "spam_word":       spam_w,
            "msg_rate":        round(rate, 1),
            "raw_count":       len(recent),
        }


# =============================================================================
# STREAM LOG — session memory / transcript
# =============================================================================

class StreamEntry:
    __slots__ = ("ts","game","balance","bet","state","balance_delta",
                 "notable","balance_readable","bet_readable")

    def __init__(self, ts="", game="", balance=0, bet=0, state="normal",
                 balance_delta=0, notable="", balance_readable=False, bet_readable=False):
        self.ts=ts; self.game=game; self.balance=balance; self.bet=bet
        self.state=state; self.balance_delta=balance_delta; self.notable=notable
        self.balance_readable=balance_readable; self.bet_readable=bet_readable

    def to_dict(self):
        return {k: getattr(self, k) for k in self.__slots__}

    @classmethod
    def from_dict(cls, d):
        e = cls()
        for k in cls.__slots__: setattr(e, k, d.get(k, getattr(e, k)))
        return e

    def to_log_line(self):
        bal   = f"${self.balance:,.0f}" if self.balance_readable and self.balance else "?"
        bet   = f"${self.bet:.2f}"      if self.bet_readable    and self.bet    else "?"
        sign  = "+" if self.balance_delta >= 0 else ""
        delta = f" ({sign}{self.balance_delta:,.0f})" if self.balance_delta else ""
        note  = f"  *** {self.notable} ***" if self.notable else ""
        return f"[{self.ts}] {self.game or '?'}  bal={bal}{delta}  bet={bet}  state={self.state}{note}"


class StreamLog:
    SUMMARY_EVERY = 10

    def __init__(self, channel: str = ""):
        self.channel               = channel
        self.entries               = []
        self.session_start_balance = None
        self.session_start_time    = ""
        self.games_seen            = []
        self._summary_cache        = ""
        self._summary_at           = -999
        safe_ch = channel.replace("/","_") if channel else "default"
        self._log_path = LOGS_DIR / f"session_{safe_ch}_{date.today().isoformat()}.json"
        self._load()

    def _load(self):
        if self._log_path.exists():
            try:
                with open(self._log_path) as f: data = json.load(f)
                self.entries               = [StreamEntry.from_dict(e) for e in data.get("entries",[])]
                self.session_start_balance = data.get("session_start_balance")
                self.session_start_time    = data.get("session_start_time","")
                self.games_seen            = data.get("games_seen",[])
                print(f"[StreamLog] Loaded {len(self.entries)} entries")
            except Exception as e:
                print(f"[StreamLog] Load failed: {e}")

    def _save(self):
        try:
            with open(self._log_path,"w") as f:
                json.dump({
                    "entries": [e.to_dict() for e in self.entries],
                    "session_start_balance": self.session_start_balance,
                    "session_start_time":    self.session_start_time,
                    "games_seen":            self.games_seen,
                }, f, indent=2)
        except Exception as e:
            print(f"[StreamLog] Save failed: {e}")

    def new_session(self):
        self.entries.clear()
        self.session_start_balance = None
        self.session_start_time    = ""
        self.games_seen            = []
        self._summary_cache        = ""
        self._summary_at           = -999
        try: self._log_path.unlink()
        except: pass

    def append(self, entry: StreamEntry):
        if not self.session_start_time: self.session_start_time = entry.ts
        if self.session_start_balance is None and entry.balance_readable and entry.balance:
            self.session_start_balance = entry.balance
        if entry.game and entry.game not in self.games_seen and entry.game != "unknown":
            self.games_seen.append(entry.game)
        self.entries.append(entry)
        if len(self.entries) % 5 == 0: self._save()

    def recent(self, n: int = 15): return self.entries[-n:]

    def recent_lines(self, n: int = 15) -> str:
        lines = [e.to_log_line() for e in self.recent(n)]
        return "\n".join(lines) if lines else "(no history yet)"

    def build_summary(self) -> str:
        n = len(self.entries)
        if self._summary_cache and (n - self._summary_at) < self.SUMMARY_EVERY:
            return self._summary_cache
        if not self.entries:
            self._summary_cache = "Session just started."
            return self._summary_cache
        last = self.entries[-1]
        sb   = self.session_start_balance
        cb   = last.balance if last.balance_readable and last.balance else None
        if sb and cb:
            diff=cb-sb; sign="up" if diff>=0 else "down"
            bal_line = f"Started ${sb:,.0f} -> now ${cb:,.0f} ({sign} ${abs(diff):,.0f})"
        elif cb: bal_line = f"Current balance: ${cb:,.0f}"
        else:    bal_line = "Balance not readable"
        deltas    = [e.balance_delta for e in self.entries if e.balance_delta]
        best=max(deltas,default=0); worst=min(deltas,default=0)
        peak_line = f"Best gain: +${best:,.0f}  Worst: ${worst:,.0f}" if best>0 or worst<0 else ""
        games_line   = f"Games: {', '.join(self.games_seen)}" if self.games_seen else ""
        notables     = [e.notable for e in self.entries[-30:] if e.notable]
        notable_line = "Recent events: " + " | ".join(notables[-5:]) if notables else ""
        elapsed_line = ""
        if self.session_start_time:
            try:
                fmt  = "%H:%M:%S"
                mins = int((datetime.strptime(last.ts,fmt) -
                            datetime.strptime(self.session_start_time,fmt)).total_seconds()/60)
                elapsed_line = f"Session ~{mins} min"
            except: pass
        parts = [p for p in [bal_line,peak_line,games_line,notable_line,elapsed_line] if p]
        self._summary_cache = "\n".join(parts); self._summary_at = n
        return self._summary_cache

    def get_verified_numbers(self) -> set:
        nums = set()
        for e in self.recent(5):
            if e.balance_readable and e.balance:
                b = e.balance
                nums.update([f"${b:,.0f}",f"${b:.0f}",f"{b:,.0f}",
                             f"${b/1000:.0f}k",f"{b/1000:.1f}k"])
            if e.bet_readable and e.bet:
                bt = e.bet
                nums.update([f"${bt:.2f}",f"${bt:.0f}",f"{bt:.2f}"])
        return nums


# =============================================================================
# STATE MACHINE
# =============================================================================

class StateMachine:
    def __init__(self):
        self._prev_game=self._prev_state=""
        self._prev_bal=self._session_start_bal=None

    def process(self, facts: dict) -> str:
        game  = facts.get("game","")
        state = facts.get("state","normal")
        bal   = facts.get("balance") if facts.get("balance_readable") else None
        bet   = facts.get("bet")     if facts.get("bet_readable")     else None
        notable = ""
        if self._session_start_bal is None and bal: self._session_start_bal=bal
        if game and self._prev_game and game.lower()!=self._prev_game.lower():
            notable = f"switched game: {self._prev_game} -> {game}"
        elif state in ("bonus","free_spins") and self._prev_state=="normal":
            notable = "bonus triggered"
        elif state=="normal" and self._prev_state in ("bonus","free_spins"):
            if bal and self._prev_bal:
                win=bal-self._prev_bal
                notable = f"bonus ended, won ${win:,.0f}" if win>0 else "bonus ended (busted)"
            else: notable = "bonus ended"
        elif bal and self._prev_bal and bet and (bal-self._prev_bal)>bet*20:
            notable = f"big win +${bal-self._prev_bal:,.0f}"
        elif bal and self._prev_bal and bet and (self._prev_bal-bal)>bet*10:
            notable = f"lost ${self._prev_bal-bal:,.0f} in one step"
        elif bal and self._session_start_bal and bal<self._session_start_bal*0.30:
            notable = "balance critically low"
        elif bal and self._session_start_bal and bal>self._session_start_bal*2.0:
            notable = "doubled up from session start"
        if game:  self._prev_game  = game
        if state: self._prev_state = state
        if bal:   self._prev_bal   = bal
        return notable


# =============================================================================
# SCREEN CAPTURE — multi-frame sharpness picker
# =============================================================================

class ScreenCapture:
    def __init__(self, monitor_index: int = 1):
        self.monitor_index = monitor_index
        self._sct = None

    def _get_sct(self):
        if self._sct is None: self._sct = mss.mss()
        return self._sct

    def _sharpness(self, img: Image.Image) -> float:
        if not _NUMPY: return 1.0
        try:
            gray = np.array(img.convert("L"), dtype=float)
            lap  = (np.roll(gray,1,0)+np.roll(gray,-1,0)+
                    np.roll(gray,1,1)+np.roll(gray,-1,1)-4*gray)
            return float(np.var(lap))
        except: return 1.0

    def grab_best(self, n_frames: int = 3, delay: float = 0.8) -> tuple:
        sct=self._get_sct(); monitors=sct.monitors
        idx=min(self.monitor_index, len(monitors)-1); mon=monitors[idx]
        best_img=None; best_s=-1.0
        for i in range(n_frames):
            if i>0: time.sleep(delay)
            try:
                raw=sct.grab(mon); img=Image.frombytes("RGB",raw.size,raw.bgra,"raw","BGRX")
                s=self._sharpness(img)
                if s>best_s: best_s=s; best_img=img
            except Exception as e: print(f"[Screen] Frame {i} error: {e}")
        if best_img is None: raise RuntimeError("All screen capture frames failed")
        full=best_img.copy(); full.thumbnail((768,432),Image.Resampling.LANCZOS)
        buf=io.BytesIO(); full.save(buf,format="JPEG",quality=70)
        full_b64=base64.b64encode(buf.getvalue()).decode()
        thumb=best_img.copy(); thumb.thumbnail((320,180),Image.Resampling.LANCZOS)
        buf2=io.BytesIO(); thumb.save(buf2,format="JPEG",quality=50)
        return full_b64, base64.b64encode(buf2.getvalue()).decode()


# =============================================================================
# CALL 1 — SCREEN ANALYZER (Haiku + vision)
# =============================================================================

ANALYZER_SYSTEM = """You are a screen reading assistant for a Stake casino gambling stream on Kick.com.
Your ONLY job is to extract factual information from the screenshot.
Do NOT generate chat comments. Do NOT guess. Report ONLY what you can clearly see.

Extract:
- game: slot/game name if visible, else "unknown"
- balance: current balance as number, null if not clearly visible
- balance_readable: true only if clearly legible
- bet: current bet as number, null if not clearly visible
- bet_readable: true only if clearly legible
- state: one of: "normal" "bonus" "free_spins" "big_win" "dead_spin" "bust" "loading" "unknown"
- win_amount: win shown on screen right now, null if none
- screen_quality: one of: "clear" "blurry" "loading" "obscured"

Rules: Never estimate. Only report what is literally visible.

JSON only:
{"game":"...","balance":null,"balance_readable":false,"bet":null,"bet_readable":false,"state":"unknown","win_amount":null,"screen_quality":"clear"}"""


class ScreenAnalyzer:
    def __init__(self, client: Anthropic, model: str):
        self.client=client; self.model=model; self.backoff=1.0

    def analyze(self, image_b64: str) -> dict:
        try:
            resp=self.client.messages.create(
                model=self.model, max_tokens=300, system=ANALYZER_SYSTEM,
                messages=[{"role":"user","content":[
                    {"type":"image","source":{"type":"base64",
                     "media_type":"image/jpeg","data":image_b64}},
                    {"type":"text","text":"Extract screen facts. JSON only."}
                ]}])
            self.backoff=1.0
            raw=resp.content[0].text.strip()
            raw=re.sub(r"^```[a-z]*\n?","",raw,flags=re.MULTILINE)
            raw=re.sub(r"\n?```$","",raw,flags=re.MULTILINE)
            return json.loads(raw.strip())
        except json.JSONDecodeError as e:
            print(f"[Analyzer] JSON error: {e}"); return None
        except Exception as e:
            err=str(e); print(f"[Analyzer] API error: {err}")
            if "429" in err or "rate" in err.lower():
                time.sleep(self.backoff); self.backoff=min(self.backoff*2,60)
            return None


# =============================================================================
# LOCAL VALIDATOR — zero API cost
# =============================================================================

_WIN_WORDS  = {"gooo","lets go","big win","pog","pogchamp","yooo","cracked","boomed","sent it"}
_LOSS_WORDS = {"dead spin","rigged","sadge","copium","never lucky","cooked"}
_BOT_TELLS  = {"as an ai","i am a bot","i'm a bot","language model","as a viewer bot"}

def _sim(a: str, b: str) -> float:
    return SequenceMatcher(None, a.lower().strip(), b.lower().strip()).ratio()

def _get_thresholds(level: int) -> dict:
    lvl      = max(1, min(10, level))
    own_sim  = 0.95 - (lvl-1)*0.033
    chat_sim = 0.97 - (lvl-1)*0.030
    own_n    = int(5  + (lvl-1)*2)
    chat_n   = int(3  + (lvl-1))
    max_words= int(8  + (10-lvl)*2)
    return {"own_sim":own_sim,"chat_sim":chat_sim,"own_n":own_n,
            "chat_n":chat_n,"max_words":max_words,
            "check_emotion":lvl>=3,"check_numbers":lvl>=4}

def local_validate(comment: str, facts: dict, recent_posts: deque,
                   real_chat: list, verified_numbers: set,
                   aggressiveness: int = 5) -> tuple:
    c=comment.strip(); cl=c.lower(); t=_get_thresholds(aggressiveness)
    if len(c)<2: return False,"too short"
    if len(c.split())>t["max_words"]: return False,"too long"
    if any(bt in cl for bt in _BOT_TELLS): return False,"bot tell"
    if t["check_numbers"] and verified_numbers:
        for match in re.finditer(r'\$[\d,]+k?|\b\d{4,}\b', c, re.IGNORECASE):
            tok=match.group(0); norm=tok.lower().replace(",","")
            if not any(norm in v.lower().replace(",","") for v in verified_numbers):
                return False,f"hallucinated figure: {tok}"
    if t["check_emotion"]:
        state=facts.get("state","unknown")
        if state in ("dead_spin","bust") and any(w in cl for w in _WIN_WORDS):
            return False,f"win reaction on {state}"
        if state=="big_win" and any(w in cl for w in _LOSS_WORDS):
            return False,"loss reaction on big_win"
    for past in list(recent_posts)[-t["own_n"]:]:
        if _sim(c,past)>t["own_sim"]: return False,"too similar to own post"
    for msg in real_chat[-t["chat_n"]:]:
        if _sim(c,msg.get("text",""))>t["chat_sim"]: return False,"too similar to real chat"
    return True,"ok"


# =============================================================================
# CALL 2 — COMMENT GENERATOR (Sonnet, all 3 contexts)
# =============================================================================

_GEN_SYSTEM = """\
You are a real viewer in a Kick.com gambling stream chat.

PERSONA: {persona_name}
VOICE RULES: {persona_voice}

EXAMPLE COMMENTS (match this style exactly):
{persona_examples}

CRITICAL CONSTRAINTS:
- Only reference facts from VERIFIED SCREEN FACTS. If marked NOT READABLE, do not mention it.
- Do not fabricate numbers, balances, or game names.
- Synthesise all three context sources (screen, audio, chat) for the most authentic comment.

STREAM VOCABULARY:
Wins:    LETS GOOOOO, SEND IT, Pog, W, YOOO, no way that hit, PogChamp
Losses:  dead spin, Sadge, COPIUM, L, rigged, classic, cooked, never lucky
Bonus:   BONUS, fs incoming, lets go bonus, free spins PogChamp, multiplier
Emotes:  KEKW, OMEGALUL, monkaS, PauseChamp, NODDERS, ICANT, pepeLaugh
Session: he's down bad, how is he still going, variance, this game is cooked

CHAT REACTION RULES:
- If chat energy is "hype": match the energy, be louder/more excited
- If chat energy is "tilt": commiserate, be sarcastic or sympathetic
- If reply_candidate is set: occasionally reply directly to it (~30% of the time)
- If spam_word is set: it's fine to briefly join in

AUDIO REACTION RULES:
- If streamer sounds excited: react to their energy or what they said
- If streamer sounds tilted: commiserate authentically
- Use what the streamer actually said as context when relevant

RULES:
- NO period at end. Natural messy typing.
- Never say you are a bot, AI, or automated viewer.
- Sometimes 1-2 words or a single emote is the most authentic response.

OUTPUT — JSON only:
{{
  "comment": "the message",
  "confidence": 0-100,
  "reason": "one sentence why this fits",
  "should_post": true/false
}}

should_post=false if this moment genuinely does not need a comment.
confidence < 60 will be auto-skipped.
"""


class CommentGenerator:
    def __init__(self, client: Anthropic, model: str, persona_key: str):
        self.client       = client
        self.model        = model
        self.persona_key  = persona_key
        self.persona      = PERSONAS[persona_key]
        self.recent_posts = deque(maxlen=60)
        self.backoff      = 1.0
        self._lock        = threading.Lock()
        p        = self.persona
        examples = "\n".join(f'  "{ex}"' for ex in p["examples"])
        self._system = _GEN_SYSTEM.format(
            persona_name=p["name"],
            persona_voice=p["voice"],
            persona_examples=examples,
        )

    def generate(self, facts: dict, stream_log: StreamLog,
                 real_chat: list, notable: str,
                 audio_ctx: dict, chat_ctx: dict,
                 streamer_profile: StreamerProfile) -> dict:
        with self._lock:
            game  = facts.get("game","unknown")
            bal   = (f"${facts['balance']:,.2f}" if facts.get("balance_readable")
                     and facts.get("balance") else "NOT READABLE")
            bet   = (f"${facts['bet']:.2f}" if facts.get("bet_readable")
                     and facts.get("bet") else "NOT READABLE")
            state = facts.get("state","unknown")
            win   = f"${facts['win_amount']:,.0f}" if facts.get("win_amount") else "none"
            sq    = facts.get("screen_quality","clear")

            if state=="loading" or sq in ("loading","obscured"):
                return {"comment":"","confidence":0,
                        "reason":"screen unreadable","should_post":False}

            facts_block = (
                f"VERIFIED SCREEN FACTS:\n"
                f"  Game:           {game}\n"
                f"  Balance:        {bal}\n"
                f"  Bet size:       {bet}\n"
                f"  State:          {state}\n"
                f"  Win displayed:  {win}\n"
                f"  Screen quality: {sq}\n"
                f"  Notable event:  {notable if notable else 'none'}"
            )

            audio_block = (
                f"AUDIO CONTEXT (what you can hear from the stream):\n"
                f"  Streamer energy:  {audio_ctx.get('energy','unknown')}\n"
                f"  Latest speech:    {audio_ctx.get('latest','(nothing heard)')}\n"
                f"  Keywords heard:   {', '.join(audio_ctx.get('keywords',[])) or 'none'}\n"
                f"  Transcript log:   {audio_ctx.get('text_block','(no audio)')}"
            )

            chat_block = (
                f"CHAT CONTEXT:\n"
                f"  Energy:           {chat_ctx.get('energy','unknown')}\n"
                f"  Message rate:     {chat_ctx.get('msg_rate',0)} msgs/min\n"
                f"  Trending words:   {', '.join(chat_ctx.get('trending',[])) or 'none'}\n"
                f"  Spam word:        {chat_ctx.get('spam_word','none')}\n"
                f"  Reply candidate:  {chat_ctx.get('reply_candidate','none')}"
            )

            chat_lines = []
            for msg in real_chat[-20:]:
                age = int(time.time()-msg["time"])
                chat_lines.append(f"  [{age}s ago] {msg['user']}: {msg['text']}")
            raw_chat = "\n".join(chat_lines) if chat_lines else "  (no recent chat)"

            own_block = ""
            if self.recent_posts:
                own_block  = "\nYOUR RECENT COMMENTS (do NOT repeat):\n"
                own_block += "\n".join(f"  - {c}" for c in list(self.recent_posts)[-12:])

            streamer_block = (
                f"STREAMER PROFILE (persistent knowledge across all sessions):\n"
                + "\n".join(f"  {l}" for l in
                             streamer_profile.summary_for_prompt().splitlines())
            )

            user_text = (
                f"{facts_block}\n\n"
                f"{audio_block}\n\n"
                f"{chat_block}\n\n"
                f"SESSION SUMMARY:\n{stream_log.build_summary()}\n\n"
                f"RECENT SESSION LOG:\n{stream_log.recent_lines(12)}\n\n"
                f"{streamer_block}\n\n"
                f"RECENT REAL CHAT:\n{raw_chat}\n"
                f"{own_block}\n\n"
                f"Synthesise all context. Generate your comment. JSON only."
            )

            try:
                resp=self.client.messages.create(
                    model=self.model, max_tokens=250, system=self._system,
                    messages=[{"role":"user","content":user_text}])
                self.backoff=1.0
                raw=resp.content[0].text.strip()
                raw=re.sub(r"^```[a-z]*\n?","",raw,flags=re.MULTILINE)
                raw=re.sub(r"\n?```$","",raw,flags=re.MULTILINE)
                result=json.loads(raw.strip())
                comment=result.get("comment","").strip()
                words=comment.split(); max_w=self.persona.get("max_words",12)
                if len(words)>max_w:
                    comment=" ".join(words[:max_w]); result["comment"]=comment
                return result
            except json.JSONDecodeError as e:
                print(f"[Generator] JSON error: {e}"); return None
            except Exception as e:
                err=str(e); print(f"[Generator] API error: {err}")
                if "429" in err or "rate" in err.lower():
                    time.sleep(self.backoff); self.backoff=min(self.backoff*2,60)
                return None


# =============================================================================
# KICK CHAT READER
# =============================================================================

class KickChatReader:
    PUSHER_KEY = "32cbd69e4b950bf97679"
    WS_URL = ("wss://ws-us2.pusher.com/app/{key}"
              "?protocol=7&client=js&version=7.6.0&flash=false")

    def __init__(self, channel: str, on_message_cb=None):
        self.channel     = channel.lower().strip().rstrip("/").split("/")[-1]
        self.on_message  = on_message_cb
        self.messages    = deque(maxlen=60)
        self.ws          = None
        self.running     = False
        self._channel_id = None
        self._thread     = None

    def _get_channel_id(self):
        try:
            r=requests.get(f"https://kick.com/api/v1/channels/{self.channel}",
                           headers={"Accept":"application/json","User-Agent":"Mozilla/5.0"},
                           timeout=10)
            if r.status_code==200:
                return str(r.json().get("chatroom",{}).get("id",""))
        except Exception as e:
            print(f"[KickChat] Lookup failed: {e}")
        return None

    def start(self):
        self.running = True
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self):
        self.running = False
        if self.ws:
            try: self.ws.close()
            except: pass

    def _loop(self):
        while self.running:
            try:
                self._channel_id = self._get_channel_id()
                if not self._channel_id: time.sleep(10); continue
                url = self.WS_URL.format(key=self.PUSHER_KEY)
                self.ws = websocket.WebSocketApp(
                    url, on_open=self._on_open, on_message=self._on_raw,
                    on_error=lambda ws,e: None, on_close=lambda ws,c,m: None)
                self.ws.run_forever(ping_interval=30, ping_timeout=10)
            except Exception as e:
                print(f"[KickChat] Loop error: {e}")
            if self.running: time.sleep(5)

    def _on_open(self, ws):
        ws.send(json.dumps({
            "event": "pusher:subscribe",
            "data":  {"auth":"","channel":f"chatrooms.{self._channel_id}.v2"}
        }))

    def _on_raw(self, ws, raw):
        try:
            data=json.loads(raw); event=data.get("event","")
            if event=="pusher:connection_established": self._on_open(ws)
            elif event=="App\\Events\\ChatMessageEvent":
                d=json.loads(data.get("data","{}"))
                u=d.get("sender",{}).get("username",""); txt=d.get("content","")
                if u and txt:
                    entry={"user":u,"text":txt,"time":time.time()}
                    self.messages.append(entry)
                    if self.on_message: self.on_message(entry)
        except: pass

    def get_recent(self, n: int = 25) -> list:
        return list(self.messages)[-n:]


# =============================================================================
# CHAT POSTER
# =============================================================================

class ChatPoster:
    def __init__(self, target_x=None, target_y=None):
        self.target_x=target_x; self.target_y=target_y
        self.posted_count=0; self._lock=threading.Lock()

    def set_target(self, x, y):   self.target_x=x; self.target_y=y
    def clear_target(self):        self.target_x=None; self.target_y=None
    def has_target(self) -> bool:  return self.target_x is not None and self.target_y is not None

    def post(self, comment: str) -> bool:
        with self._lock:
            try:
                pyautogui.PAUSE=0.02; pyautogui.FAILSAFE=True
                if self.has_target():
                    jx=self.target_x+random.randint(-3,3)
                    jy=self.target_y+random.randint(-3,3)
                    pyautogui.moveTo(jx,jy,duration=random.uniform(0.08,0.18))
                    pyautogui.click(); time.sleep(random.uniform(0.15,0.30))
                pyautogui.hotkey("ctrl","shift","end"); time.sleep(0.05)
                pyautogui.press("delete"); time.sleep(random.uniform(0.10,0.22))
                for char in comment:
                    if char==" ": pyautogui.press("space")
                    elif char.isascii() and char.isprintable():
                        pyautogui.typewrite(char,interval=0)
                    else:
                        try: pyperclip.copy(char); pyautogui.hotkey("ctrl","v")
                        except: pass
                    time.sleep(random.uniform(0.018,0.055))
                time.sleep(random.uniform(0.08,0.22)); pyautogui.press("enter")
                self.posted_count+=1; return True
            except pyautogui.FailSafeException:
                print("[Poster] Failsafe triggered"); return False
            except Exception as e:
                print(f"[Poster] Error: {e}"); return False

    def test_post(self) -> bool:
        with self._lock:
            try:
                pyautogui.PAUSE=0.02; pyautogui.FAILSAFE=True
                if self.has_target():
                    pyautogui.moveTo(self.target_x,self.target_y,
                                     duration=random.uniform(0.1,0.2))
                    pyautogui.click(); time.sleep(0.2)
                test="test123"; pyautogui.typewrite(test,interval=0.05); time.sleep(0.3)
                for _ in range(len(test)): pyautogui.press("backspace"); time.sleep(0.04)
                return True
            except Exception as e:
                print(f"[Poster] Test error: {e}"); return False


# =============================================================================
# MANAGER SERVER + CLIENT
# =============================================================================

class ManagerServer:
    MIN_POST_GAP = 8

    def __init__(self, port: int, password: str):
        self.port=port; self.password=password; self.workers={}
        self.channel_last_post={}; self._lock=threading.Lock()
        self.app=Flask(__name__); self.on_event=None; self._setup_routes()

    def _auth(self, req) -> bool:
        return req.headers.get("X-Password")==self.password

    def _setup_routes(self):
        app = self.app

        @app.route("/api/worker/register", methods=["POST"])
        def register():
            if not self._auth(flask_request): return jsonify({"error":"unauthorized"}),401
            d=flask_request.json or {}
            wid=d.get("worker_id",str(uuid.uuid4())[:8]); ch=d.get("channel","")
            with self._lock:
                self.workers[wid]={
                    "worker_id":wid,"persona":d.get("persona","?"),"channel":ch,
                    "last_seen":time.time(),"last_post":0,"posted_count":0}
                if self.on_event: self.on_event("worker_join",self.workers[wid])
            return jsonify({"ok":True,"channel":ch})

        @app.route("/api/worker/heartbeat", methods=["POST"])
        def heartbeat():
            if not self._auth(flask_request): return jsonify({"error":"unauthorized"}),401
            d=flask_request.json or {}; wid=d.get("worker_id")
            with self._lock:
                if wid in self.workers:
                    self.workers[wid]["last_seen"]=time.time()
                    return jsonify({"ok":True,"channel":self.workers[wid].get("channel","")})
            return jsonify({"ok":False})

        @app.route("/api/worker/can_post", methods=["POST"])
        def can_post():
            if not self._auth(flask_request): return jsonify({"error":"unauthorized"}),401
            ch=(flask_request.json or {}).get("channel","")
            elapsed=time.time()-self.channel_last_post.get(ch,0)
            return jsonify({"allowed":elapsed>=self.MIN_POST_GAP})

        @app.route("/api/worker/posted", methods=["POST"])
        def posted():
            if not self._auth(flask_request): return jsonify({"error":"unauthorized"}),401
            d=flask_request.json or {}; wid=d.get("worker_id"); ch=d.get("channel","")
            with self._lock:
                self.channel_last_post[ch]=time.time()
                if wid in self.workers:
                    self.workers[wid]["last_post"]=time.time()
                    self.workers[wid]["posted_count"]+=1
                if self.on_event:
                    self.on_event("post",{"worker_id":wid,"channel":ch,"comment":d.get("comment","")})
            return jsonify({"ok":True})

        @app.route("/api/worker/disconnect", methods=["POST"])
        def disconnect():
            if not self._auth(flask_request): return jsonify({"error":"unauthorized"}),401
            wid=(flask_request.json or {}).get("worker_id")
            with self._lock:
                if wid in self.workers:
                    self.workers[wid]["status"]="offline"
                    if self.on_event: self.on_event("worker_leave",self.workers[wid])
            return jsonify({"ok":True})

        @app.route("/api/set_channel", methods=["POST"])
        def set_channel():
            if not self._auth(flask_request): return jsonify({"error":"unauthorized"}),401
            d=flask_request.json or {}; ch=d.get("channel",""); tgt=d.get("worker_id","all")
            with self._lock:
                for wid,w in self.workers.items():
                    if tgt=="all" or wid==tgt: w["channel"]=ch
                if self.on_event: self.on_event("channel_change",{"target":tgt,"channel":ch})
            return jsonify({"ok":True})

        @app.route("/api/status", methods=["GET"])
        def status():
            if not self._auth(flask_request): return jsonify({"error":"unauthorized"}),401
            with self._lock: return jsonify({"workers":list(self.workers.values())})

    def start(self):
        import logging; logging.getLogger("werkzeug").setLevel(logging.ERROR)
        threading.Thread(
            target=lambda: self.app.run(host="0.0.0.0",port=self.port,
                                        debug=False,use_reloader=False),
            daemon=True).start()
        print(f"[Manager] Server on port {self.port}")

    def get_workers(self) -> list:
        now=time.time()
        with self._lock:
            out=[]
            for w in self.workers.values():
                wc=dict(w); wc["online"]=(now-w.get("last_seen",0))<20; out.append(wc)
            return out

    def push_channel(self, ch: str, worker_id: str = "all"):
        with self._lock:
            for wid,w in self.workers.items():
                if worker_id=="all" or wid==worker_id: w["channel"]=ch


class ManagerClient:
    def __init__(self, url, password, worker_id, persona, channel):
        self.url=url.rstrip("/"); self.password=password
        self.worker_id=worker_id; self.persona=persona
        self.channel=channel; self.connected=False
        self._running=False; self._assigned=channel

    def _h(self):
        return {"X-Password":self.password,"X-Worker-ID":self.worker_id,
                "Content-Type":"application/json"}

    def connect(self) -> bool:
        try:
            r=requests.post(f"{self.url}/api/worker/register",
                            json={"worker_id":self.worker_id,"persona":self.persona,
                                  "channel":self.channel},
                            headers=self._h(),timeout=5)
            if r.status_code==200:
                self.connected=True
                self._assigned=r.json().get("channel",self.channel)
                self._running=True
                threading.Thread(target=self._heartbeat_loop,daemon=True).start()
                return True
        except Exception as e: print(f"[ManagerClient] Connect failed: {e}")
        return False

    def _heartbeat_loop(self):
        while self._running:
            try:
                r=requests.post(f"{self.url}/api/worker/heartbeat",
                                json={"worker_id":self.worker_id},
                                headers=self._h(),timeout=3)
                if r.status_code==200:
                    self.connected=True
                    ch=r.json().get("channel")
                    if ch: self._assigned=ch
                else: self.connected=False
            except: self.connected=False
            time.sleep(10)

    def can_post(self) -> bool:
        if not self.connected: return True
        try:
            r=requests.post(f"{self.url}/api/worker/can_post",
                            json={"worker_id":self.worker_id,"channel":self._assigned},
                            headers=self._h(),timeout=3)
            return r.json().get("allowed",True) if r.status_code==200 else True
        except: self.connected=False; return True

    def report_post(self, comment: str):
        try:
            requests.post(f"{self.url}/api/worker/posted",
                          json={"worker_id":self.worker_id,"channel":self._assigned,
                                "comment":comment},
                          headers=self._h(),timeout=3)
        except: pass

    def stop(self):
        self._running=False
        try:
            requests.post(f"{self.url}/api/worker/disconnect",
                          json={"worker_id":self.worker_id},
                          headers=self._h(),timeout=2)
        except: pass


# =============================================================================
# BOT ENGINE
# =============================================================================

class BotEngine(QObject):
    sig_log     = pyqtSignal(str, str)
    sig_comment = pyqtSignal(dict)
    sig_preview = pyqtSignal(bytes)
    sig_stats   = pyqtSignal(dict)
    sig_status  = pyqtSignal(bool)
    sig_chat    = pyqtSignal(dict)
    sig_summary = pyqtSignal(str)
    sig_audio   = pyqtSignal(str)

    def __init__(self, config: dict):
        super().__init__()
        self.config=config; self.running=False; self._thread=None
        self.screen=None; self.analyzer=None; self.generator=None
        self.stream_log=None; self.streamer_profile=None
        self.state_machine=StateMachine()
        self.chat_analyzer=ChatAnalyzer()
        self.chat_reader=None; self.manager_client=None
        self.audio_capture=None; self.transcriber=None
        self.audio_log=AudioLog()
        tx=config.get("chat_target_x"); ty=config.get("chat_target_y")
        self.poster=ChatPoster(tx,ty)
        self.stats={
            "cycles":0,"analyze_calls":0,"generate_calls":0,
            "generated":0,"local_rejected":0,"posted":0,
            "errors":0,"audio_transcribed":0
        }
        self._last_post_time=0
        self._last_audio_time=0

    def log(self, msg: str, level: str = "info"):
        self.sig_log.emit(msg, level)

    def set_chat_target(self, x: int, y: int):
        self.poster.set_target(x,y)
        self.config["chat_target_x"]=x; self.config["chat_target_y"]=y
        self.log(f"Target: ({x},{y})")

    def new_session(self):
        if self.stream_log: self.stream_log.new_session()
        self.state_machine=StateMachine()
        self.log("New session started")

    def start(self) -> tuple:
        if self.running: return False,"Already running"
        cfg = self.config
        key = cfg.get("anthropic_api_key","").strip()
        if not key or len(key)<20: return False,"No valid API key"
        channel = cfg.get("kick_channel","").strip().rstrip("/").split("/")[-1]
        if not channel: return False,"No channel configured"
        persona_key = cfg.get("persona","")
        if persona_key not in PERSONAS:
            persona_key=assign_persona(); cfg["persona"]=persona_key; save_config(cfg)
        self.log(f"Persona: {PERSONAS[persona_key]['name']}")

        self.stream_log       = StreamLog(channel)
        self.streamer_profile = StreamerProfile(channel)
        self.log(f"Profile: {self.streamer_profile._data['sessions_watched']} prev sessions")

        client = Anthropic(api_key=key)
        self.analyzer  = ScreenAnalyzer(client, cfg.get("analyze_model","claude-haiku-4-5-20251001"))
        self.generator = CommentGenerator(client, cfg.get("generate_model","claude-sonnet-4-20250514"), persona_key)
        self.log(f"Analyze: {cfg.get('analyze_model')}  Generate: {cfg.get('generate_model')}")

        try:
            self.screen = ScreenCapture(cfg.get("monitor",1))
            self.log(f"Screen capture ready (monitor {cfg.get('monitor',1)})")
        except Exception as e:
            return False,f"Screen: {e}"

        self.chat_reader = KickChatReader(channel, lambda m: self.sig_chat.emit(m))
        self.chat_reader.start()
        self.log(f"Connecting chat: {channel}")

        if cfg.get("audio_enabled") and cfg.get("audio_mode","disabled")!="disabled":
            self._start_audio(cfg)

        mgr_url = cfg.get("manager_url","").strip()
        if mgr_url:
            self.manager_client = ManagerClient(
                mgr_url, cfg.get("manager_password",""),
                cfg.get("worker_id",""), persona_key, channel)
            if self.manager_client.connect():
                self.log(f"Manager connected: {mgr_url}")
            else:
                self.log("Manager unreachable — solo mode","warn")
                self.manager_client=None
        else:
            self.log("Manager unreachable — solo mode")

        self.running=True; self.sig_status.emit(True)
        self._thread=threading.Thread(target=self._loop,daemon=True)
        self._thread.start()
        self.log(f"Running! Interval ~{cfg.get('interval',12)}s")
        return True,"OK"

    def _start_audio(self, cfg: dict):
        mode   = cfg.get("audio_mode","local")
        device = cfg.get("audio_device",-1)
        device = None if device==-1 else device
        if mode=="local":
            if not _WHISPER_LOCAL:
                self.log("openai-whisper not installed — audio disabled","warn"); return
            self.transcriber = LocalWhisperTranscriber(cfg.get("whisper_model","base"))
            self.transcriber.load_async()
        elif mode=="openai_api":
            if not _OPENAI:
                self.log("openai package not installed — audio disabled","warn"); return
            self.transcriber = OpenAIAPITranscriber(cfg.get("openai_api_key",""))
            if not self.transcriber.ready:
                self.log(f"OpenAI transcriber error: {self.transcriber.error}","warn"); return
        self.audio_capture = AudioCapture(device)
        if self.audio_capture.start():
            self.log(f"Audio capture started ({mode})")
        else:
            self.log(f"Audio capture failed: {self.audio_capture.error}","warn")
            self.audio_capture=None

    def stop(self):
        self.running=False
        if self.chat_reader:    self.chat_reader.stop();    self.chat_reader=None
        if self.manager_client: self.manager_client.stop(); self.manager_client=None
        if self.audio_capture:  self.audio_capture.stop();  self.audio_capture=None
        if self.streamer_profile: self.streamer_profile.end_session()
        self.analyzer=self.generator=self.screen=self.transcriber=None
        self.sig_status.emit(False)
        self.log("Stopped")

    def _loop(self):
        cfg=self.config; interval=float(cfg.get("interval",12))
        persona=PERSONAS.get(cfg.get("persona",""),{}); skip_chance=persona.get("skip_chance",0.25)
        min_gap=float(cfg.get("min_post_gap",15))
        time.sleep(3)
        while self.running:
            self._cycle(skip_chance,min_gap)
            time.sleep(max(5, interval+random.uniform(-2,5)))

    def _process_audio(self):
        if not self.audio_capture or not self.transcriber: return
        chunk=None
        while True:
            c=self.audio_capture.get_chunk()
            if c is None: break
            chunk=c
        if chunk and (time.time()-self._last_audio_time)>=4.5:
            if isinstance(self.transcriber,LocalWhisperTranscriber) and not self.transcriber.ready:
                return
            pcm,sr=chunk
            transcript=self.transcriber.transcribe(pcm,sr)
            if transcript:
                self.audio_log.append(transcript)
                self.stats["audio_transcribed"]+=1
                self.sig_audio.emit(transcript)
                self._last_audio_time=time.time()

    def _cycle(self, skip_chance: float, min_gap: float):
        self.stats["cycles"]+=1; n=self.stats["cycles"]
        try:
            self._process_audio()

            full_b64,thumb_b64=self.screen.grab_best(n_frames=3,delay=0.8)
            self.sig_preview.emit(base64.b64decode(thumb_b64))

            if random.random()<skip_chance:
                self.log(f"#{n} skipped (persona)")
                self.sig_stats.emit(dict(self.stats)); return

            if self.manager_client and self.manager_client.connected:
                if not self.manager_client.can_post():
                    self.log(f"#{n} skipped (manager gap)")
                    self.sig_stats.emit(dict(self.stats)); return
            else:
                gap=time.time()-self._last_post_time
                if gap<min_gap:
                    self.log(f"#{n} skipped (gap {gap:.0f}s/{min_gap:.0f}s)")
                    self.sig_stats.emit(dict(self.stats)); return

            # CALL 1
            self.stats["analyze_calls"]+=1
            self.log(f"#{n} — Analyzing screen...")
            facts=self.analyzer.analyze(full_b64)
            if facts is None:
                self.stats["errors"]+=1
                self.log(f"#{n} — Analyzer failed","error")
                self.sig_stats.emit(dict(self.stats)); return

            sq=facts.get("screen_quality","clear")
            self.log(f"#{n} — {facts.get('game','?')} | "
                     f"bal={facts.get('balance','?')} readable={facts.get('balance_readable')} | "
                     f"state={facts.get('state','?')} | quality={sq}")

            if sq in ("loading","obscured"):
                self.log(f"#{n} skipped (screen {sq})","warn")
                self.sig_stats.emit(dict(self.stats)); return

            # State machine
            notable=self.state_machine.process(facts)
            if notable: self.log(f"#{n} Notable: {notable}")

            # Chat + Audio context
            real_chat = self.chat_reader.get_recent(30) if self.chat_reader else []
            chat_ctx  = self.chat_analyzer.analyze(real_chat)
            audio_ctx = self.audio_log.analyze()

            # Timing filter
            state    = facts.get("state","normal")
            prev     = self.stream_log.entries[-1] if self.stream_log.entries else None
            bal_delta=0
            if (prev and prev.balance_readable and facts.get("balance_readable")
                    and facts.get("balance") and prev.balance):
                bal_delta=facts["balance"]-prev.balance
            bet_val   = facts.get("bet") or 1
            quiet_screen = state=="normal" and abs(bal_delta)<bet_val and not notable
            quiet_chat   = chat_ctx["energy"]=="bored"
            quiet_audio  = audio_ctx["energy"] in ("quiet","calm") and not audio_ctx["keywords"]
            if quiet_screen and quiet_chat and quiet_audio:
                self.log(f"#{n} skipped (all contexts quiet)")
                self.sig_stats.emit(dict(self.stats)); return

            # StreamLog + Profile
            ts=datetime.now().strftime("%H:%M:%S")
            entry=StreamEntry(ts=ts,game=facts.get("game","unknown"),
                              balance=facts.get("balance") or 0,bet=facts.get("bet") or 0,
                              state=state,balance_delta=bal_delta,notable=notable,
                              balance_readable=facts.get("balance_readable",False),
                              bet_readable=facts.get("bet_readable",False))
            self.stream_log.append(entry)
            self.streamer_profile.update_cycle(facts,notable)
            if n%5==0: self.sig_summary.emit(self.stream_log.build_summary())

            # CALL 2
            self.stats["generate_calls"]+=1
            self.log(f"#{n} — Generating (chat:{chat_ctx['energy']} audio:{audio_ctx['energy']})...")
            result=self.generator.generate(
                facts=facts,stream_log=self.stream_log,real_chat=real_chat,
                notable=notable,audio_ctx=audio_ctx,chat_ctx=chat_ctx,
                streamer_profile=self.streamer_profile)

            if result is None:
                self.stats["errors"]+=1
                self.log(f"#{n} — Generator failed","error")
                self.sig_stats.emit(dict(self.stats)); return

            comment=result.get("comment","").strip()
            confidence=result.get("confidence",0)
            should=result.get("should_post",False)
            reason=result.get("reason","")
            self.log(f"#{n} — '{comment}' conf={confidence} should={should}")

            if not should or confidence<60 or not comment:
                self.log(f"#{n} skipped (conf={confidence} should={should})","warn")
                self.sig_stats.emit(dict(self.stats)); return

            # Local Validator
            aggr=int(self.config.get("aggressiveness",5))
            ok,rej=local_validate(
                comment=comment,facts=facts,
                recent_posts=self.generator.recent_posts,
                real_chat=real_chat,
                verified_numbers=self.stream_log.get_verified_numbers(),
                aggressiveness=aggr)
            if not ok:
                self.stats["local_rejected"]+=1
                self.log(f"#{n} — Local rejected: {rej}","warn")
                self.sig_stats.emit(dict(self.stats)); return

            # All gates passed
            self.stats["generated"]+=1
            self.sig_comment.emit({
                "text":comment,"time":ts,"cycle":n,
                "confidence":confidence,"reason":reason,"notable":notable,
                "chat_energy":chat_ctx["energy"],"audio_energy":audio_ctx["energy"],
            })

            if not self.poster.has_target():
                self.log("No target set — use Pick Target","warn")
                self.generator.recent_posts.append(comment)
                self.sig_stats.emit(dict(self.stats)); return

            self.log(f"#{n} — Posting: '{comment}'")
            if self.poster.post(comment):
                self.stats["posted"]+=1; self._last_post_time=time.time()
                self.generator.recent_posts.append(comment)
                if self.manager_client and self.manager_client.connected:
                    self.manager_client.report_post(comment)
                self.log(f"#{n} Posted")
            else:
                self.stats["errors"]+=1
                self.log(f"#{n} Post failed","error")

        except Exception as e:
            self.stats["errors"]+=1
            self.log(f"#{n} — Exception: {e}","error")
            traceback.print_exc()
        self.sig_stats.emit(dict(self.stats))


# =============================================================================
# STYLES
# =============================================================================

STYLE = """
QMainWindow, QWidget { background:#0d0d14; color:#e0e0ee;
                       font-family:'Segoe UI',Arial,sans-serif; }
QLabel               { color:#e0e0ee; }
QLabel#dim           { color:#888; font-size:11px; }
QLineEdit, QComboBox, QSpinBox, QDoubleSpinBox {
    background:#1e1e2e; border:1px solid #2a2a3e; border-radius:4px;
    color:#e0e0ee; padding:6px 10px; font-size:13px; }
QLineEdit:focus, QComboBox:focus { border-color:#00d4aa; }
QPushButton { border-radius:6px; font-weight:700; font-size:13px;
              padding:8px 20px; border:none; }
QPushButton#start        { background:#00d4aa; color:#000; }
QPushButton#start:hover  { background:#00ffcc; }
QPushButton#stop         { background:#ff4466; color:#fff; }
QPushButton#stop:hover   { background:#ff6688; }
QPushButton#save         { background:#1e1e2e; color:#e0e0ee;
                           border:1px solid #2a2a3e; }
QPushButton#save:hover   { background:#2a2a3e; }
QPushButton#pick_target  { background:#553399; color:#fff; }
QPushButton#pick_target:hover { background:#7744bb; }
QPushButton#test_post    { background:#224488; color:#fff; }
QPushButton#test_post:hover  { background:#3366aa; }
QPushButton#new_session  { background:#1a2a1a; color:#00d4aa;
                           border:1px solid #00d4aa; }
QTextEdit { background:#0a0a10; border:1px solid #1a1a2e; border-radius:4px;
            color:#aac; font-family:Consolas,monospace; font-size:11px; }
QGroupBox { border:1px solid #2a2a3e; border-radius:6px; margin-top:12px;
            padding-top:8px; color:#888; font-size:11px; }
QGroupBox::title { subcontrol-origin:margin; left:10px; padding:0 5px;
                   color:#888; letter-spacing:1px; }
QScrollBar:vertical { background:#0d0d14; width:8px; border-radius:4px; }
QScrollBar::handle:vertical { background:#2a2a3e; border-radius:4px; min-height:20px; }
QTabWidget::pane      { border:1px solid #2a2a3e; }
QTabBar::tab          { background:#161622; color:#888; padding:6px 16px;
                        border-radius:4px 4px 0 0; margin-right:2px; }
QTabBar::tab:selected { background:#1e1e2e; color:#e0e0ee; }
QCheckBox { color:#e0e0ee; }
QCheckBox::indicator { width:14px; height:14px; border:1px solid #2a2a3e;
                       border-radius:3px; background:#1e1e2e; }
QCheckBox::indicator:checked { background:#00d4aa; }
"""


# =============================================================================
# TARGET PICKER DIALOG — floating coordinate tracker
# =============================================================================

def _get_physical_cursor_pos() -> tuple:
    """
    Get cursor position in PHYSICAL pixels — what pyautogui actually uses.
    Qt's QCursor.pos() returns logical (DPI-scaled) coords which differ on
    scaled displays (e.g. 150% DPI scale makes Qt coords ~0.67x physical).
    We read directly from Windows via ctypes to bypass Qt's scaling entirely.
    Falls back to pyautogui.position() if ctypes fails.
    """
    try:
        import ctypes
        class POINT(ctypes.Structure):
            _fields_ = [("x", ctypes.c_long), ("y", ctypes.c_long)]
        pt = POINT()
        ctypes.windll.user32.GetCursorPos(ctypes.byref(pt))
        return pt.x, pt.y
    except Exception:
        try:
            return pyautogui.position()
        except Exception:
            pos = QCursor.pos()
            return pos.x(), pos.y()


class TargetPickerDialog(QDialog):
    """
    Small always-on-top window for picking the chat input coordinates.
    Uses physical pixel coordinates (same as pyautogui) via ctypes,
    bypassing Qt's DPI scaling which causes wrong positions on scaled displays.

    Workflow:
      1. Move mouse to the Kick chat input box
      2. Watch the X/Y update live — these are the ACTUAL pyautogui coords
      3. Click "Lock Position" to save those coords
      4. Click Confirm
    """
    coords_set = pyqtSignal(int, int)

    def __init__(self, parent=None, current_x=None, current_y=None):
        super().__init__(parent,
            Qt.WindowType.Window |
            Qt.WindowType.WindowStaysOnTopHint |
            Qt.WindowType.Tool)
        self.setWindowTitle("Pick Chat Target")
        self.setFixedSize(380, 300)
        self.setStyleSheet(STYLE)
        self._locked_x  = current_x
        self._locked_y  = current_y
        self._live      = True   # True = showing live pos, False = locked
        self._mouse_timer = QTimer(self)
        self._mouse_timer.timeout.connect(self._update_mouse)
        self._mouse_timer.start(50)
        self._build_ui(current_x, current_y)

    def _build_ui(self, cur_x, cur_y):
        lay = QVBoxLayout(self)
        lay.setContentsMargins(16, 16, 16, 16)
        lay.setSpacing(10)

        # Live position display
        live_grp = QGroupBox("Physical Pixel Position (pyautogui coords)")
        lg = QHBoxLayout(live_grp); lg.setContentsMargins(12, 10, 12, 10)
        self._live_lbl = QLabel("X: ---   Y: ---")
        self._live_lbl.setStyleSheet(
            "font-size:22px;font-weight:700;color:#00d4aa;"
            "font-family:Consolas,monospace;letter-spacing:2px;")
        self._live_lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
        lg.addWidget(self._live_lbl)
        lay.addWidget(live_grp)

        # Lock button
        self._lock_btn = QPushButton("Lock Position")
        self._lock_btn.setObjectName("pick_target")
        self._lock_btn.setMinimumHeight(44)
        self._lock_btn.clicked.connect(self._lock_position)
        lay.addWidget(self._lock_btn)

        self._hint_lbl = QLabel(
            "Move mouse over the Kick chat input box — position updates live.\n"
            "Click Lock Position when the coords look right.")
        self._hint_lbl.setObjectName("dim")
        self._hint_lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self._hint_lbl.setWordWrap(True)
        lay.addWidget(self._hint_lbl)

        # Manual entry
        man_grp = QGroupBox("Or Enter Manually")
        mg = QHBoxLayout(man_grp); mg.setContentsMargins(12, 10, 12, 10)
        mg.addWidget(QLabel("X:"))
        self._x_inp = QSpinBox(); self._x_inp.setRange(0, 19999)
        self._x_inp.setValue(cur_x or 0); mg.addWidget(self._x_inp)
        mg.addSpacing(8)
        mg.addWidget(QLabel("Y:"))
        self._y_inp = QSpinBox(); self._y_inp.setRange(0, 19999)
        self._y_inp.setValue(cur_y or 0); mg.addWidget(self._y_inp)
        set_btn = QPushButton("Use These")
        set_btn.setObjectName("save")
        set_btn.clicked.connect(self._manual_set)
        mg.addWidget(set_btn)
        lay.addWidget(man_grp)

        # Confirm / Cancel
        btn_row = QHBoxLayout()
        ok_btn  = QPushButton("Confirm")
        ok_btn.setObjectName("start")
        ok_btn.clicked.connect(self._confirm)
        can_btn = QPushButton("Cancel")
        can_btn.setObjectName("save")
        can_btn.clicked.connect(self.reject)
        btn_row.addWidget(ok_btn); btn_row.addWidget(can_btn)
        lay.addLayout(btn_row)

        # Show current if already set
        if cur_x and cur_y:
            self._hint_lbl.setText(
                f"Current target: ({cur_x}, {cur_y}) — move mouse to update")

    def _update_mouse(self):
        x, y = _get_physical_cursor_pos()
        self._live_lbl.setText(f"X: {x}   Y: {y}")
        # Always keep spinboxes in sync with live position while not locked
        if self._live:
            self._x_inp.setValue(x)
            self._y_inp.setValue(y)

    def _lock_position(self):
        x, y = _get_physical_cursor_pos()
        self._locked_x = x
        self._locked_y = y
        self._live     = False
        self._x_inp.setValue(x)
        self._y_inp.setValue(y)
        self._lock_btn.setText(f"Locked at ({x}, {y}) — click to re-lock")
        self._lock_btn.setStyleSheet(
            "background:#00d4aa;color:#000;font-weight:700;"
            "border-radius:6px;padding:8px;font-size:13px;")
        self._hint_lbl.setText(
            f"Locked: ({x}, {y})  Click Confirm to save, or move mouse and re-lock.")
        self._hint_lbl.setStyleSheet("color:#00d4aa;font-size:12px;")

    def _manual_set(self):
        self._live = False
        x = self._x_inp.value(); y = self._y_inp.value()
        self._locked_x = x; self._locked_y = y
        self._lock_btn.setText(f"Locked at ({x}, {y}) — click to re-lock")
        self._lock_btn.setStyleSheet(
            "background:#ffaa00;color:#000;font-weight:700;"
            "border-radius:6px;padding:8px;font-size:13px;")
        self._hint_lbl.setText(f"Manual: ({x}, {y}) — click Confirm to save")
        self._hint_lbl.setStyleSheet("color:#ffaa00;font-size:12px;")

    def _confirm(self):
        if not self._locked_x and not self._locked_y:
            QMessageBox.warning(self, "No position",
                "Move mouse to the chat input and click Lock Position first.")
            return
        self.coords_set.emit(self._locked_x, self._locked_y)
        self.accept()

    def closeEvent(self, event):
        self._mouse_timer.stop()
        event.accept()


# =============================================================================
# UI COMPONENTS
# =============================================================================

class StatusDot(QLabel):
    def __init__(self):
        super().__init__(); self.setFixedSize(12,12); self.set_status(False)
    def set_status(self, active: bool):
        c="#00d4aa" if active else "#ff4466"
        self.setStyleSheet(f"background:{c};border-radius:6px;")


class CommentCard(QFrame):
    def __init__(self, data: dict):
        super().__init__()
        self.setStyleSheet(
            "QFrame{background:#161622;border:1px solid #2a2a3e;border-radius:6px;}")
        lay=QHBoxLayout(self); lay.setContentsMargins(12,8,12,8)
        left=QVBoxLayout()
        t=QLabel(data.get("text",""))
        t.setStyleSheet("font-size:14px;font-weight:600;color:#e0e0ee;")
        t.setWordWrap(True)
        parts=[]
        if data.get("reason"):       parts.append(data["reason"])
        if data.get("notable"):      parts.append(f"Notable: {data['notable']}")
        if data.get("chat_energy"):  parts.append(f"chat:{data['chat_energy']}")
        if data.get("audio_energy"): parts.append(f"audio:{data['audio_energy']}")
        info=QLabel("  |  ".join(parts))
        info.setStyleSheet("font-size:10px;color:#555577;"); info.setWordWrap(True)
        left.addWidget(t); left.addWidget(info)
        right=QVBoxLayout()
        right.setAlignment(Qt.AlignmentFlag.AlignRight|Qt.AlignmentFlag.AlignVCenter)
        conf=data.get("confidence",0)
        col="#00d4aa" if conf>=80 else "#ffaa00" if conf>=60 else "#ff4466"
        cl=QLabel(f"{conf}%")
        cl.setStyleSheet(f"color:{col};font-size:12px;font-weight:700;")
        tl=QLabel(f"{data.get('time','')} #{data.get('cycle','?')}")
        tl.setStyleSheet("color:#555577;font-size:10px;font-family:monospace;")
        right.addWidget(cl); right.addWidget(tl)
        lay.addLayout(left,3); lay.addLayout(right,1)


# =============================================================================
# WORKER WINDOW
# =============================================================================

class WorkerWindow(QMainWindow):
    def __init__(self, config: dict):
        super().__init__()
        self.config=config; self.engine=BotEngine(config)
        self._connect_signals(); self._build_ui()
        self.setWindowTitle("Kick Chat Bot")
        self.setMinimumSize(840,1020)
        self.setStyleSheet(STYLE)

    def _connect_signals(self):
        e=self.engine
        e.sig_log.connect(self._on_log)
        e.sig_comment.connect(self._on_comment)
        e.sig_preview.connect(self._on_preview)
        e.sig_stats.connect(self._on_stats)
        e.sig_status.connect(self._on_status)
        e.sig_chat.connect(self._on_chat)
        e.sig_summary.connect(self._on_summary)
        e.sig_audio.connect(self._on_audio)

    def _build_ui(self):
        central=QWidget(); self.setCentralWidget(central)
        root=QVBoxLayout(central)
        root.setContentsMargins(16,16,16,16); root.setSpacing(8)

        # Header
        hdr=QHBoxLayout()
        ttl=QLabel("Kick Chat Bot")
        ttl.setStyleSheet("font-size:20px;font-weight:700;")
        p_name=PERSONAS.get(self.config.get("persona",""),{}).get("name","Unassigned")
        self.persona_lbl=QLabel(f"Persona: {p_name}")
        self.persona_lbl.setObjectName("dim")
        wid_lbl=QLabel(f"ID: {self.config.get('worker_id','?')[:8]}")
        wid_lbl.setObjectName("dim")
        hdr.addWidget(ttl); hdr.addStretch()
        hdr.addWidget(self.persona_lbl); hdr.addWidget(wid_lbl)
        root.addLayout(hdr)

        # Config
        cfg_grp=QGroupBox("Configuration")
        cg=QGridLayout(cfg_grp); cg.setSpacing(7)

        cg.addWidget(QLabel("Kick Channel"),0,0)
        self.ch_inp=QLineEdit(self.config.get("kick_channel",""))
        self.ch_inp.setPlaceholderText("kick.com/channelname  or  channelname")
        cg.addWidget(self.ch_inp,0,1,1,3)

        cg.addWidget(QLabel("API Key"),1,0)
        self.key_inp=QLineEdit(self.config.get("anthropic_api_key",""))
        self.key_inp.setEchoMode(QLineEdit.EchoMode.Password)
        self.key_inp.setPlaceholderText("sk-ant-api03-...")
        cg.addWidget(self.key_inp,1,1,1,3)

        cg.addWidget(QLabel("Manager URL"),2,0)
        self.mgr_inp=QLineEdit(self.config.get("manager_url",""))
        self.mgr_inp.setPlaceholderText("http://192.168.1.x:8888  (optional)")
        cg.addWidget(self.mgr_inp,2,1,1,2)
        cg.addWidget(QLabel("Mgr Pass"),2,3)
        self.mgr_pw_inp=QLineEdit(self.config.get("manager_password",""))
        self.mgr_pw_inp.setEchoMode(QLineEdit.EchoMode.Password)
        cg.addWidget(self.mgr_pw_inp,2,4)

        cg.addWidget(QLabel("Monitor"),3,0)
        self.mon_spin=QSpinBox(); self.mon_spin.setRange(1,8)
        self.mon_spin.setValue(int(self.config.get("monitor",1)))
        cg.addWidget(self.mon_spin,3,1)
        cg.addWidget(QLabel("Interval(s)"),3,2)
        self.interval_spin=QSpinBox(); self.interval_spin.setRange(5,120)
        self.interval_spin.setValue(int(self.config.get("interval",12)))
        cg.addWidget(self.interval_spin,3,3)
        cg.addWidget(QLabel("Min Gap(s)"),3,4)
        self.gap_spin=QSpinBox(); self.gap_spin.setRange(5,300)
        self.gap_spin.setValue(int(self.config.get("min_post_gap",15)))
        cg.addWidget(self.gap_spin,3,5)

        cg.addWidget(QLabel("Analyze Model"),4,0)
        self.analyze_inp=QLineEdit(self.config.get("analyze_model","claude-haiku-4-5-20251001"))
        cg.addWidget(self.analyze_inp,4,1,1,2)
        cg.addWidget(QLabel("Generate Model"),4,3)
        self.generate_inp=QLineEdit(self.config.get("generate_model","claude-sonnet-4-20250514"))
        cg.addWidget(self.generate_inp,4,4,1,2)

        cg.addWidget(QLabel("Persona"),5,0)
        self.persona_combo=QComboBox()
        for k,v in PERSONAS.items(): self.persona_combo.addItem(v["name"],k)
        cur_p=self.config.get("persona","")
        idx=list(PERSONAS.keys()).index(cur_p) if cur_p in PERSONAS else 0
        self.persona_combo.setCurrentIndex(idx)
        cg.addWidget(self.persona_combo,5,1,1,2)
        cg.addWidget(QLabel("Check Strictness"),5,3)
        self.aggr_spin=QSpinBox(); self.aggr_spin.setRange(1,10)
        self.aggr_spin.setValue(int(self.config.get("aggressiveness",5)))
        self.aggr_spin.valueChanged.connect(self._update_aggr_label)
        cg.addWidget(self.aggr_spin,5,4)
        self.aggr_lbl=QLabel(); self.aggr_lbl.setObjectName("dim")
        cg.addWidget(self.aggr_lbl,5,5)
        self._update_aggr_label(self.aggr_spin.value())

        # Audio
        aud_grp=QGroupBox("Audio (Whisper Transcription)")
        ag=QGridLayout(aud_grp); ag.setSpacing(7)

        self.audio_chk=QCheckBox("Enable audio transcription")
        self.audio_chk.setChecked(self.config.get("audio_enabled",False))
        self.audio_chk.stateChanged.connect(self._toggle_audio_fields)
        ag.addWidget(self.audio_chk,0,0,1,2)

        ag.addWidget(QLabel("Mode"),1,0)
        self.audio_mode_combo=QComboBox()
        self.audio_mode_combo.addItem("Local Whisper (free, no extra API key)","local")
        self.audio_mode_combo.addItem("OpenAI API (paid, faster)","openai_api")
        cur_mode=self.config.get("audio_mode","local")
        self.audio_mode_combo.setCurrentIndex(0 if cur_mode=="local" else 1)
        ag.addWidget(self.audio_mode_combo,1,1,1,2)

        ag.addWidget(QLabel("Whisper Model"),2,0)
        self.whisper_combo=QComboBox()
        for m in ["tiny","base","small","medium"]: self.whisper_combo.addItem(m)
        self.whisper_combo.setCurrentText(self.config.get("whisper_model","base"))
        ag.addWidget(self.whisper_combo,2,1)

        ag.addWidget(QLabel("OpenAI Key"),2,2)
        self.oai_key_inp=QLineEdit(self.config.get("openai_api_key",""))
        self.oai_key_inp.setEchoMode(QLineEdit.EchoMode.Password)
        self.oai_key_inp.setPlaceholderText("sk-... (OpenAI API mode only)")
        ag.addWidget(self.oai_key_inp,2,3,1,2)

        ag.addWidget(QLabel("Audio Device"),3,0)
        self.audio_dev_combo=QComboBox()
        self.audio_dev_combo.addItem("Default (auto-detect loopback)",-1)
        for idx,name in AudioCapture.list_devices():
            self.audio_dev_combo.addItem(f"{idx}: {name}",idx)
        saved_dev=self.config.get("audio_device",-1)
        for i in range(self.audio_dev_combo.count()):
            if self.audio_dev_combo.itemData(i)==saved_dev:
                self.audio_dev_combo.setCurrentIndex(i); break
        ag.addWidget(self.audio_dev_combo,3,1,1,3)

        avail=[]
        avail.append("sounddevice " + ("OK" if _SOUNDDEVICE else "missing"))
        avail.append("whisper "     + ("OK" if _WHISPER_LOCAL else "missing (pip install openai-whisper)"))
        avail.append("openai "      + ("OK" if _OPENAI else "missing (pip install openai)"))
        self.audio_status_lbl=QLabel("  |  ".join(avail))
        self.audio_status_lbl.setObjectName("dim")
        ag.addWidget(self.audio_status_lbl,4,0,1,5)

        # Target + Save
        btn_row=QHBoxLayout()
        self.pick_btn=QPushButton("Pick Target")
        self.pick_btn.setObjectName("pick_target")
        self.pick_btn.clicked.connect(self._pick_target)
        self.test_btn=QPushButton("Test Post")
        self.test_btn.setObjectName("test_post")
        self.test_btn.clicked.connect(self._test_post)
        self.target_lbl=QLabel("No target")
        self.target_lbl.setObjectName("dim")
        tx=self.config.get("chat_target_x"); ty=self.config.get("chat_target_y")
        if tx and ty: self.target_lbl.setText(f"Target: ({tx},{ty})")
        save_btn=QPushButton("Save")
        save_btn.setObjectName("save")
        save_btn.clicked.connect(self._save_config)
        btn_row.addWidget(self.pick_btn); btn_row.addWidget(self.test_btn)
        btn_row.addWidget(self.target_lbl); btn_row.addStretch()
        btn_row.addWidget(save_btn)

        # Control
        ctrl_row=QHBoxLayout()
        self.start_btn=QPushButton("START")
        self.start_btn.setObjectName("start")
        self.start_btn.setMinimumHeight(42)
        self.start_btn.clicked.connect(self._start)
        self.stop_btn=QPushButton("STOP")
        self.stop_btn.setObjectName("stop")
        self.stop_btn.setMinimumHeight(42)
        self.stop_btn.setEnabled(False)
        self.stop_btn.clicked.connect(self._stop)
        self.dot=StatusDot()
        self.status_lbl=QLabel("Idle"); self.status_lbl.setObjectName("dim")
        ctrl_row.addWidget(self.dot); ctrl_row.addWidget(self.status_lbl)
        ctrl_row.addStretch()
        ctrl_row.addWidget(self.start_btn); ctrl_row.addWidget(self.stop_btn)

        self.stats_lbl=QLabel(
            "cycles:0  analyze:0  generate:0  posted:0  rejected:0  errors:0  audio:0")
        self.stats_lbl.setObjectName("dim")

        # Tabs
        tabs=QTabWidget()

        log_w=QWidget(); ll=QVBoxLayout(log_w); ll.setContentsMargins(4,4,4,4)
        self.log_view=QTextEdit(); self.log_view.setReadOnly(True)
        ll.addWidget(self.log_view); tabs.addTab(log_w,"Log")

        com_w=QWidget(); cl=QVBoxLayout(com_w); cl.setContentsMargins(4,4,4,4)
        scroll=QScrollArea(); scroll.setWidgetResizable(True)
        self._com_w=QWidget(); self._com_l=QVBoxLayout(self._com_w)
        self._com_l.setAlignment(Qt.AlignmentFlag.AlignTop); self._com_l.setSpacing(4)
        scroll.setWidget(self._com_w); cl.addWidget(scroll)
        tabs.addTab(com_w,"Comments")

        chat_w=QWidget(); chat_l=QVBoxLayout(chat_w); chat_l.setContentsMargins(4,4,4,4)
        self.chat_feed=QTextEdit(); self.chat_feed.setReadOnly(True)
        chat_l.addWidget(self.chat_feed); tabs.addTab(chat_w,"Live Chat")

        aud_w=QWidget(); aud_l=QVBoxLayout(aud_w); aud_l.setContentsMargins(4,4,4,4)
        self.audio_feed=QTextEdit(); self.audio_feed.setReadOnly(True)
        aud_l.addWidget(QLabel("Whisper transcription from stream audio:"))
        aud_l.addWidget(self.audio_feed); tabs.addTab(aud_w,"Audio Transcript")

        mem_w=QWidget(); ml=QVBoxLayout(mem_w); ml.setContentsMargins(4,4,4,4)
        ns_btn=QPushButton("New Session")
        ns_btn.setObjectName("new_session")
        ns_btn.clicked.connect(self._new_session)
        self.sum_view=QTextEdit(); self.sum_view.setReadOnly(True)
        self.log_text=QTextEdit(); self.log_text.setReadOnly(True)
        ml.addWidget(ns_btn)
        ml.addWidget(QLabel("Session Summary:")); ml.addWidget(self.sum_view,1)
        ml.addWidget(QLabel("Session Log:")); ml.addWidget(self.log_text,2)
        tabs.addTab(mem_w,"Session Memory")

        prof_w=QWidget(); pl=QVBoxLayout(prof_w); pl.setContentsMargins(4,4,4,4)
        self.profile_view=QTextEdit(); self.profile_view.setReadOnly(True)
        self.profile_view.setPlainText("Start the bot to load streamer profile.")
        ref_btn=QPushButton("Refresh"); ref_btn.setObjectName("save")
        ref_btn.clicked.connect(self._refresh_profile)
        pl.addWidget(ref_btn); pl.addWidget(self.profile_view)
        tabs.addTab(prof_w,"Streamer Profile")

        preview_grp=QGroupBox("Screen Preview")
        pv_l=QHBoxLayout(preview_grp)
        self.preview_lbl=QLabel("No preview yet")
        self.preview_lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.preview_lbl.setFixedHeight(90)
        self.preview_lbl.setStyleSheet("background:#0a0a10;color:#555;")
        pv_l.addWidget(self.preview_lbl)

        root.addWidget(cfg_grp); root.addWidget(aud_grp)
        root.addLayout(btn_row); root.addLayout(ctrl_row)
        root.addWidget(self.stats_lbl)
        root.addWidget(tabs,1); root.addWidget(preview_grp)

        self._toggle_audio_fields()

    def _toggle_audio_fields(self):
        enabled=self.audio_chk.isChecked()
        for w in [self.audio_mode_combo,self.whisper_combo,
                  self.oai_key_inp,self.audio_dev_combo]:
            w.setEnabled(enabled)

    def _update_aggr_label(self, v):
        labels={1:"almost no filtering",2:"minimal",3:"light",4:"moderate",
                5:"balanced (default)",6:"firm",7:"strict",8:"tight",
                9:"very strict",10:"maximum"}
        self.aggr_lbl.setText(labels.get(v,""))

    def _pick_target(self):
        tx=self.config.get("chat_target_x")
        ty=self.config.get("chat_target_y")
        dlg=TargetPickerDialog(self,tx,ty)
        dlg.coords_set.connect(self._on_target_set)
        dlg.exec()

    def _on_target_set(self, x: int, y: int):
        self.engine.set_chat_target(x,y)
        self.target_lbl.setText(f"Target: ({x},{y})")
        save_config(self.config)

    def _test_post(self):
        if not self.engine.poster.has_target():
            QMessageBox.warning(self,"No target","Pick a target first."); return
        threading.Thread(target=self.engine.poster.test_post,daemon=True).start()

    def _save_config(self):
        self.config["kick_channel"]      = self.ch_inp.text().strip()
        self.config["anthropic_api_key"] = self.key_inp.text().strip()
        self.config["manager_url"]       = self.mgr_inp.text().strip()
        self.config["manager_password"]  = self.mgr_pw_inp.text().strip()
        self.config["monitor"]           = self.mon_spin.value()
        self.config["interval"]          = self.interval_spin.value()
        self.config["min_post_gap"]      = self.gap_spin.value()
        self.config["analyze_model"]     = self.analyze_inp.text().strip()
        self.config["generate_model"]    = self.generate_inp.text().strip()
        self.config["persona"]           = self.persona_combo.currentData()
        self.config["aggressiveness"]    = self.aggr_spin.value()
        self.config["audio_enabled"]     = self.audio_chk.isChecked()
        self.config["audio_mode"]        = self.audio_mode_combo.currentData()
        self.config["whisper_model"]     = self.whisper_combo.currentText()
        self.config["openai_api_key"]    = self.oai_key_inp.text().strip()
        self.config["audio_device"]      = self.audio_dev_combo.currentData()
        save_config(self.config)
        self._on_log("Saved","info")

    def _start(self):
        self._save_config()
        ok,msg=self.engine.start()
        if not ok: QMessageBox.critical(self,"Start failed",msg)

    def _stop(self): self.engine.stop()

    def _new_session(self):
        if QMessageBox.question(self,"New session","Clear session data?",
            QMessageBox.StandardButton.Yes|QMessageBox.StandardButton.No
        )==QMessageBox.StandardButton.Yes:
            self.engine.new_session()
            self.sum_view.clear(); self.log_text.clear()

    def _refresh_profile(self):
        if self.engine.streamer_profile:
            ch=self.engine.streamer_profile.channel
            self.profile_view.setPlainText(
                f"Channel: {ch}\n\n"
                +self.engine.streamer_profile.summary_for_prompt())
        else:
            self.profile_view.setPlainText("No profile loaded. Start the bot first.")

    def _on_log(self, msg: str, level: str):
        colors={"error":"#ff4466","warn":"#ffaa00","info":"#aac"}
        c=colors.get(level,"#aac"); ts=datetime.now().strftime("%H:%M:%S")
        self.log_view.append(
            f'<span style="color:#555577">[{ts}]</span> '
            f'<span style="color:{c}">{msg}</span>')
        self.log_view.verticalScrollBar().setValue(
            self.log_view.verticalScrollBar().maximum())

    def _on_comment(self, data: dict):
        card=CommentCard(data)
        self._com_l.insertWidget(0,card)
        while self._com_l.count()>50:
            item=self._com_l.takeAt(self._com_l.count()-1)
            if item.widget(): item.widget().deleteLater()

    def _on_preview(self, data: bytes):
        px=QPixmap(); px.loadFromData(data)
        self.preview_lbl.setPixmap(px.scaled(
            self.preview_lbl.width(),self.preview_lbl.height(),
            Qt.AspectRatioMode.KeepAspectRatio,
            Qt.TransformationMode.SmoothTransformation))

    def _on_stats(self, stats: dict):
        self.stats_lbl.setText(
            f"cycles:{stats['cycles']}  analyze:{stats['analyze_calls']}  "
            f"generate:{stats['generate_calls']}  posted:{stats['posted']}  "
            f"rejected:{stats['local_rejected']}  errors:{stats['errors']}  "
            f"audio:{stats['audio_transcribed']}")
        if self.engine.stream_log:
            self.log_text.setPlainText(self.engine.stream_log.recent_lines(50))

    def _on_status(self, active: bool):
        self.dot.set_status(active)
        self.status_lbl.setText("Running" if active else "Idle")
        self.start_btn.setEnabled(not active)
        self.stop_btn.setEnabled(active)
        if active:
            p_name=PERSONAS.get(self.config.get("persona",""),{}).get("name","?")
            self.persona_lbl.setText(f"Persona: {p_name}")
            QTimer.singleShot(2000,self._refresh_profile)

    def _on_chat(self, msg: dict):
        ts=datetime.fromtimestamp(msg["time"]).strftime("%H:%M:%S")
        self.chat_feed.append(
            f'<span style="color:#555577">[{ts}]</span> '
            f'<span style="color:#00d4aa">{msg["user"]}</span>: '
            f'<span style="color:#cce">{msg["text"]}</span>')
        self.chat_feed.verticalScrollBar().setValue(
            self.chat_feed.verticalScrollBar().maximum())

    def _on_summary(self, text: str):
        self.sum_view.setPlainText(text)

    def _on_audio(self, transcript: str):
        ts=datetime.now().strftime("%H:%M:%S")
        self.audio_feed.append(
            f'<span style="color:#555577">[{ts}]</span> '
            f'<span style="color:#cc88ff">{transcript}</span>')
        self.audio_feed.verticalScrollBar().setValue(
            self.audio_feed.verticalScrollBar().maximum())

    def closeEvent(self, event):
        if self.engine.running: self.engine.stop()
        event.accept()


# =============================================================================
# MANAGER WINDOW
# =============================================================================

class WorkerRow(QFrame):
    def __init__(self, w: dict):
        super().__init__()
        self.setStyleSheet(
            "QFrame{background:#161622;border:1px solid #2a2a3e;border-radius:6px;}")
        lay=QHBoxLayout(self); lay.setContentsMargins(12,8,12,8)
        dot=QLabel("*")
        dot.setStyleSheet(
            f"color:{'#00d4aa' if w.get('online') else '#ff4466'};font-size:14px;")
        lay.addWidget(dot)
        col=QVBoxLayout()
        top=QLabel(f"{w.get('worker_id','?')}  |  "
                   f"{w.get('persona','?').replace('_',' ').title()}")
        top.setStyleSheet("font-weight:600;font-size:13px;")
        last=w.get("last_post",0)
        last_str=f"{int(time.time()-last)}s ago" if last else "never"
        bot=QLabel(f"Channel: {w.get('channel','?')}  |  "
                   f"Posted: {w.get('posted_count',0)}  |  Last: {last_str}")
        bot.setStyleSheet("color:#888;font-size:11px;")
        col.addWidget(top); col.addWidget(bot)
        lay.addLayout(col); lay.addStretch()


class ManagerWindow(QMainWindow):
    sig_event=pyqtSignal(str,dict)

    def __init__(self, config: dict):
        super().__init__()
        self.config=config
        self.server=ManagerServer(
            config.get("server_port",8888),
            config.get("server_password","changeme"))
        self.server.on_event=lambda e,d: self.sig_event.emit(e,d)
        self.sig_event.connect(self._handle_event)
        self._build_ui()
        self.setWindowTitle("Bot Manager")
        self.setMinimumSize(780,580)
        self.setStyleSheet(STYLE)
        self.server.start()
        ip=self._local_ip(); port=config.get("server_port",8888)
        self._log(f"Running at http://{ip}:{port}")
        self._log(f"Password: {config.get('server_password','changeme')}")
        self._timer=QTimer()
        self._timer.timeout.connect(self._refresh)
        self._timer.start(3000)

    def _local_ip(self):
        try:
            s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
            s.connect(("8.8.8.8",80)); ip=s.getsockname()[0]; s.close(); return ip
        except: return "127.0.0.1"

    def _build_ui(self):
        central=QWidget(); self.setCentralWidget(central)
        root=QVBoxLayout(central)
        root.setContentsMargins(16,16,16,16); root.setSpacing(10)

        hdr=QHBoxLayout(); hdr.addWidget(QLabel("Bot Manager")); hdr.addStretch()
        self.addr_lbl=QLabel(
            f"http://{self._local_ip()}:{self.config.get('server_port',8888)}")
        self.addr_lbl.setObjectName("dim"); hdr.addWidget(self.addr_lbl)
        root.addLayout(hdr)

        ch_grp=QGroupBox("Push Channel to All Workers"); chl=QHBoxLayout(ch_grp)
        self.push_inp=QLineEdit(); self.push_inp.setPlaceholderText("channelname")
        pb=QPushButton("Push to ALL"); pb.setObjectName("start")
        pb.clicked.connect(self._push_all)
        chl.addWidget(self.push_inp,3); chl.addWidget(pb)
        root.addWidget(ch_grp)

        srv_grp=QGroupBox("Server Settings"); sg=QGridLayout(srv_grp)
        sg.addWidget(QLabel("Port"),0,0)
        self.port_spin=QSpinBox(); self.port_spin.setRange(1024,65535)
        self.port_spin.setValue(int(self.config.get("server_port",8888)))
        sg.addWidget(self.port_spin,0,1)
        sg.addWidget(QLabel("Password"),0,2)
        self.pw_inp=QLineEdit(self.config.get("server_password","changeme"))
        self.pw_inp.setEchoMode(QLineEdit.EchoMode.Password)
        sg.addWidget(self.pw_inp,0,3)
        sg.addWidget(QLabel("Min gap(s)"),0,4)
        self.gap_spin=QSpinBox(); self.gap_spin.setRange(3,120)
        self.gap_spin.setValue(8)
        self.gap_spin.valueChanged.connect(lambda v: setattr(self.server,"MIN_POST_GAP",v))
        sg.addWidget(self.gap_spin,0,5)
        svb=QPushButton("Save"); svb.setObjectName("save")
        svb.clicked.connect(self._save)
        sg.addWidget(svb,0,6)
        root.addWidget(srv_grp)

        wk_grp=QGroupBox("Connected Workers"); wkl=QVBoxLayout(wk_grp)
        scroll=QScrollArea(); scroll.setWidgetResizable(True)
        self._wk_w=QWidget(); self._wk_l=QVBoxLayout(self._wk_w)
        self._wk_l.setAlignment(Qt.AlignmentFlag.AlignTop)
        self._wk_l.setSpacing(4)
        scroll.setWidget(self._wk_w); wkl.addWidget(scroll)
        root.addWidget(wk_grp,2)

        lg_grp=QGroupBox("Activity Log"); ll=QVBoxLayout(lg_grp)
        self.log_view=QTextEdit(); self.log_view.setReadOnly(True)
        self.log_view.setFixedHeight(150); ll.addWidget(self.log_view)
        root.addWidget(lg_grp)

    def _save(self):
        self.config["server_port"]=self.port_spin.value()
        pw=self.pw_inp.text().strip()
        if pw: self.config["server_password"]=pw; self.server.password=pw
        save_config(self.config); self._log("Saved")

    def _push_all(self):
        ch=self.push_inp.text().strip().rstrip("/").split("/")[-1]
        if not ch: QMessageBox.warning(self,"Error","Enter a channel."); return
        self.server.push_channel(ch); self._log(f"Pushed '{ch}' to all workers")

    def _refresh(self):
        while self._wk_l.count():
            item=self._wk_l.takeAt(0)
            if item.widget(): item.widget().deleteLater()
        workers=self.server.get_workers()
        if not workers:
            lbl=QLabel("No workers connected yet.")
            lbl.setAlignment(Qt.AlignmentFlag.AlignCenter)
            lbl.setObjectName("dim"); self._wk_l.addWidget(lbl)
        else:
            for w in sorted(workers,key=lambda x:x.get("online",False),reverse=True):
                self._wk_l.addWidget(WorkerRow(w))

    def _handle_event(self, event: str, data: dict):
        msgs={
            "worker_join":    f"Joined: {data.get('worker_id')} ({data.get('persona')})",
            "worker_leave":   f"Left: {data.get('worker_id')}",
            "post":           f"[{data.get('channel')}] {data.get('worker_id')}: {data.get('comment','')}",
            "channel_change": f"Channel -> {data.get('channel')}",
        }
        self._log(msgs.get(event,f"{event}: {data}"))

    def _log(self, msg: str):
        ts=datetime.now().strftime("%H:%M:%S")
        self.log_view.append(
            f'<span style="color:#555577">[{ts}]</span> '
            f'<span style="color:#aac">{msg}</span>')
        self.log_view.verticalScrollBar().setValue(
            self.log_view.verticalScrollBar().maximum())

    def closeEvent(self, event):
        self._timer.stop(); event.accept()


# =============================================================================
# ENTRY POINT
# =============================================================================

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--manager",action="store_true")
    args=parser.parse_args()
    cfg=load_config()
    if not cfg.get("persona") or cfg["persona"] not in PERSONAS:
        cfg["persona"]=assign_persona(); save_config(cfg)
    if args.manager: cfg["mode"]="manager"
    app=QApplication(sys.argv); app.setStyle("Fusion")
    if cfg.get("mode")=="manager":
        win=ManagerWindow(cfg)
    else:
        win=WorkerWindow(cfg)
    win.show(); sys.exit(app.exec())


if __name__=="__main__":
    main()
