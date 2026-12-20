const express = require("express");
const http = require("http");
const path = require("path");
const os = require("os");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = process.env.PORT || 3000;
const HEALTH_CHECK_INTERVAL_MS = 15 * 60 * 1000;
const STREAM_TIMEOUT_MS = 6000;
const HEALTH_CHECK_BATCH_SIZE = 20;
const ALLOW_HTTP_STREAMS = process.env.ALLOW_HTTP === "true";

// Official iptv-org playlists
const PLAYLISTS = {
  in: {
    name: "India",
    url: "https://iptv-org.github.io/iptv/countries/in.m3u",
    limit: 1000,
  },
  global: {
    name: "Global (Top 600)",
    url: "https://iptv-org.github.io/iptv/index.m3u",
    limit: 600,
  },
  us: {
    name: "USA",
    url: "https://iptv-org.github.io/iptv/countries/us.m3u",
    limit: 500,
  },
  uk: {
    name: "UK",
    url: "https://iptv-org.github.io/iptv/countries/uk.m3u",
    limit: 300,
  },
  jp: {
    name: "Japan",
    url: "https://iptv-org.github.io/iptv/countries/jp.m3u",
    limit: 300,
  },
};

// In-memory cache: { countryCode: { channels: [], lastChecked: number, isChecking: boolean } }
const channelCache = {};

// Active TV pairing rooms: Map<roomCode, tvSocketId>
const tvRooms = new Map();

// --- Static Files & Page Routes ---
app.use(express.static(path.join(__dirname, "public")));

// "/" automatically serves public/index.html (Home selector)
app.get("/tv", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "tv.html"));
});

app.get("/remote", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "remote.html"));
});

// --- Utility Functions ---
function getLocalIP() {
  const interfaces = os.networkInterfaces();
  for (const name of Object.keys(interfaces)) {
    for (const iface of interfaces[name]) {
      if (iface.family === "IPv4" && !iface.internal) {
        return iface.address;
      }
    }
  }
  return "localhost";
}

function parseM3U(m3uText, limit) {
  const lines = m3uText.split(/\r?\n/);
  const channels = [];
  let current = null;

  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line) continue;

    if (line.startsWith("#EXTINF:")) {
      const name = line.split(",").pop()?.trim() || "Unknown Channel";
      const logoMatch = line.match(/tvg-logo="([^"]*)"/);
      const groupMatch = line.match(/group-title="([^"]*)"/);
      const cleanGroup =
        groupMatch && groupMatch[1].trim()
          ? groupMatch[1].split(";")[0].trim()
          : "General";

      current = {
        id: channels.length + 1,
        name,
        logo: logoMatch ? logoMatch[1] : "",
        group: cleanGroup,
        url: "",
        userAgent: "",
        referrer: "",
        status: "checking", // "online" | "unverified" | "offline" | "checking"
      };
    } else if (line.startsWith("#EXTVLCOPT:") && current) {
      const opt = line.slice("#EXTVLCOPT:".length);
      if (opt.startsWith("http-user-agent=")) {
        current.userAgent = opt.slice("http-user-agent=".length).trim();
      } else if (opt.startsWith("http-referrer=")) {
        current.referrer = opt.slice("http-referrer=".length).trim();
      }
    } else if (!line.startsWith("#") && current) {
      const isHttps = line.startsWith("https://");
      const isHttp = ALLOW_HTTP_STREAMS && line.startsWith("http://");
      const isDash = line.toLowerCase().includes(".mpd");

      // Keep HTTPS HLS streams (including redirect links without .m3u8 in the URL)
      if ((isHttps || isHttp) && !isDash) {
        current.url = line;
        channels.push(current);
      }
      current = null;

      if (channels.length >= limit) break;
    }
  }

  return channels;
}

// Verify stream responds with a valid M3U8 header without downloading large payloads
async function checkStreamStatus(channel) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), STREAM_TIMEOUT_MS);

  const headers = {
    "User-Agent": channel.userAgent || "Mozilla/5.0",
    Accept: "*/*",
  };
  if (channel.referrer) {
    headers.Referer = channel.referrer;
  }

  try {
    const res = await fetch(channel.url, {
      method: "GET",
      signal: controller.signal,
      headers,
    });

    // Cloud server IPs often hit 403 on geo-blocked or hotlink-protected streams
    if (res.status === 403) {
      await res.body?.cancel().catch(() => {});
      return "unverified";
    }
    if (!res.ok || !res.body) return "offline";

    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let sample = "";

    while (sample.length < 512) {
      const { done, value } = await reader.read();
      if (done) break;

      sample += decoder.decode(value, { stream: true });
      if (sample.includes("#EXTM3U")) {
        await reader.cancel().catch(() => {});
        return "online";
      }
    }

    await reader.cancel().catch(() => {});
    return sample.includes("#EXTM3U") ? "online" : "offline";
  } catch {
    return "offline";
  } finally {
    clearTimeout(timer);
  }
}

// Run parallel health checks in batches and push live status updates to connected TVs
async function runHealthCheck(countryCode) {
  const entry = channelCache[countryCode];
  if (!entry || entry.isChecking) return;

  entry.isChecking = true;

  for (let i = 0; i < entry.channels.length; i += HEALTH_CHECK_BATCH_SIZE) {
    const batch = entry.channels.slice(i, i + HEALTH_CHECK_BATCH_SIZE);

    const updates = await Promise.all(
      batch.map(async (channel) => {
        // Purana: const status = await checkStreamStatus(channel.url);
        const status = await checkStreamStatus(channel);
        channel.status = status;
        return { id: channel.id, status };
      })
    );

    io.emit("channel-status-batch", { country: countryCode, updates });
  }

  entry.lastChecked = Date.now();
  entry.isChecking = false;
  console.log(
    `[Health Check Done] ${countryCode.toUpperCase()} (${entry.channels.length} channels)`
  );
}

async function loadCountryPlaylist(countryCode) {
  const config = PLAYLISTS[countryCode];

  if (!channelCache[countryCode]) {
    const res = await fetch(config.url);
    if (!res.ok) {
      throw new Error(`Playlist request failed with status ${res.status}`);
    }

    const m3uText = await res.text();
    const channels = parseM3U(m3uText, config.limit);

    channelCache[countryCode] = {
      channels,
      lastChecked: 0,
      isChecking: false,
    };

    // Start background checking immediately without delaying the API response
    runHealthCheck(countryCode);
  }

  return channelCache[countryCode].channels;
}

// --- API Routes ---
app.get("/api/meta", (req, res) => {
  const countries = Object.entries(PLAYLISTS).map(([code, data]) => ({
    code,
    name: data.name,
  }));

  res.json({
    countries,
    remoteUrl: `http://${getLocalIP()}:${PORT}`,
  });
});

app.get("/api/channels/:country", async (req, res) => {
  const country = req.params.country.toLowerCase();
  if (!PLAYLISTS[country]) {
    return res.status(400).json({ error: "Unsupported country" });
  }

  try {
    const channels = await loadCountryPlaylist(country);
    res.json({ country, channels });
  } catch (err) {
    console.error("Playlist fetch error:", err.message);
    res.status(500).json({ error: "Failed to load playlist" });
  }
});

// Periodically re-verify cached playlists so revived/dead streams stay updated
setInterval(() => {
  for (const countryCode of Object.keys(channelCache)) {
    console.log(`[Scheduled Check] Re-verifying ${countryCode}...`);
    runHealthCheck(countryCode);
  }
}, HEALTH_CHECK_INTERVAL_MS);

// --- Socket.io Remote Pairing ---
function generateRoomCode() {
  let code;
  do {
    code = Math.floor(1000 + Math.random() * 9000).toString();
  } while (tvRooms.has(code));
  return code;
}

io.on("connection", (socket) => {
  // 1. TV generates a 4-digit pairing code
  socket.on("tv-register", () => {
    if (socket.data.role === "tv" && socket.data.roomCode) {
      tvRooms.delete(socket.data.roomCode);
      socket.leave(socket.data.roomCode);
    }

    const code = generateRoomCode();
    tvRooms.set(code, socket.id);
    socket.data.roomCode = code;
    socket.data.role = "tv";
    socket.join(code);
    socket.emit("tv-code", { code });
  });

  // 2. Phone remote joins using the TV's 4-digit code
  socket.on("remote-join", ({ code }) => {
    const cleanCode = String(code || "").trim();
    if (!cleanCode || !tvRooms.has(cleanCode)) {
      return socket.emit("remote-error", {
        message: "Invalid code. Check TV screen.",
      });
    }

    socket.data.roomCode = cleanCode;
    socket.data.role = "remote";
    socket.join(cleanCode);

    socket.emit("remote-paired", { code: cleanCode });
    io.to(tvRooms.get(cleanCode)).emit("tv-remote-status", { connected: true });
  });

  // 3. Forward remote button actions to the paired TV
  socket.on("remote-command", ({ code, action }) => {
    const cleanCode = String(code || "").trim();
    const tvSocketId = tvRooms.get(cleanCode);

    if (
      tvSocketId &&
      socket.data.role === "remote" &&
      socket.data.roomCode === cleanCode
    ) {
      io.to(tvSocketId).emit("tv-command", { action });
    }
  });

  // 4. Clean up rooms on disconnect
  socket.on("disconnect", () => {
    const { roomCode, role } = socket.data;
    if (!roomCode) return;

    if (role === "tv") {
      tvRooms.delete(roomCode);
      socket.to(roomCode).emit("remote-disconnected");
    } else if (role === "remote") {
      const tvSocketId = tvRooms.get(roomCode);
      if (tvSocketId) {
        io.to(tvSocketId).emit("tv-remote-status", { connected: false });
      }
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  const localIP = getLocalIP();
  console.log(`\nHome Page (Local):    http://localhost:${PORT}`);
  console.log(`Home Page (Phone):    http://${localIP}:${PORT}`);
  console.log(`Direct TV Page:       http://localhost:${PORT}/tv`);
  console.log(`Direct Remote Page:   http://${localIP}:${PORT}/remote\n`);
});