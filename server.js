const express = require("express");
const http = require("http");
const path = require("path");
const os = require("os");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = process.env.PORT || 3000;

// Official iptv-org playlists
const PLAYLISTS = {
  in: { name: "India", url: "https://iptv-org.github.io/iptv/countries/in.m3u", limit: 250 },
  global: { name: "Global (Top 200)", url: "https://iptv-org.github.io/iptv/index.m3u", limit: 200 },
  us: { name: "USA", url: "https://iptv-org.github.io/iptv/countries/us.m3u", limit: 200 },
  uk: { name: "UK", url: "https://iptv-org.github.io/iptv/countries/uk.m3u", limit: 150 },
  jp: { name: "Japan", url: "https://iptv-org.github.io/iptv/countries/jp.m3u", limit: 150 },
};

// In-memory cache: { countryCode: { channels: [...], lastChecked: timestamp, isChecking: bool } }
const channelCache = {};

// Active TV pairing rooms: { "4829": tvSocketId }
const tvRooms = new Map();

app.use(express.static(path.join(__dirname, "public")));

app.get("/remote", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "remote.html"));
});

// Get laptop's local Wi-Fi IP so phone can connect easily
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

// Parse .m3u playlist text into clean channel objects
function parseM3U(text, limit) {
  const lines = text.split(/\r?\n/);
  const channels = [];
  let current = null;

  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line) continue;

    if (line.startsWith("#EXTINF:")) {
      const nameMatch = line.split(",").pop()?.trim() || "Unknown Channel";
      const logoMatch = line.match(/tvg-logo="([^"]*)"/);
      const groupMatch = line.match(/group-title="([^"]*)"/);

      current = {
        id: channels.length + 1,
        name: nameMatch,
        logo: logoMatch ? logoMatch[1] : "",
        group: groupMatch && groupMatch[1].trim()
            ? groupMatch[1].split(";")[0].trim()
            : "General",
        url: "",
        status: "checking", // "online" | "offline" | "checking"
      };
    } else if (!line.startsWith("#") && current) {
      // Only keep playable HLS (.m3u8) streams for browser compatibility
      if (line.startsWith("https://") && line.includes(".m3u8")) {
        current.url = line;
        channels.push(current);
      }
      current = null;
      if (channels.length >= limit) break;
    }
  }
  return channels;
}

// Test a single stream URL with a fast 4-second timeout
async function checkStreamStatus(url) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 4000);

  try {
    const res = await fetch(url, {
      method: "GET",
      signal: controller.signal,
      headers: { "User-Agent": "Mozilla/5.0" },
    });
    clearTimeout(timer);

    if (!res.ok) return "offline";

    // Read a tiny snippet to confirm it's actually an M3U8 playlist
    const text = await res.text();
    return text.includes("#EXTM3U") ? "online" : "offline";
  } catch {
    clearTimeout(timer);
    return "offline";
  }
}

// Run parallel health checks in batches of 15 and push live updates to clients
async function runHealthCheck(countryCode) {
  const entry = channelCache[countryCode];
  if (!entry || entry.isChecking) return;

  entry.isChecking = true;
  const BATCH_SIZE = 15;

  for (let i = 0; i < entry.channels.length; i += BATCH_SIZE) {
    const batch = entry.channels.slice(i, i + BATCH_SIZE);

    const updates = await Promise.all(
      batch.map(async (channel) => {
        const status = await checkStreamStatus(channel.url);
        channel.status = status;
        return { id: channel.id, status };
      })
    );

    // Push real-time status updates to all connected TVs watching this country
    io.emit("channel-status-batch", { country: countryCode, updates });
  }

  entry.lastChecked = Date.now();
  entry.isChecking = false;
  console.log(`[Health Check Done] ${countryCode.toUpperCase()} (${entry.channels.length} channels)`);
}

// Fetch playlist (from cache if available) and trigger background health check
async function loadCountryPlaylist(countryCode) {
  const config = PLAYLISTS[countryCode] || PLAYLISTS.in;

  if (!channelCache[countryCode]) {
    const res = await fetch(config.url);
    const m3uText = await res.text();
    const channels = parseM3U(m3uText, config.limit);

    channelCache[countryCode] = {
      channels,
      lastChecked: 0,
      isChecking: false,
    };

    // Start health checking in background immediately
    runHealthCheck(countryCode);
  }

  return channelCache[countryCode].channels;
}

// API: Return available countries + server LAN IP
app.get("/api/meta", (req, res) => {
  const countries = Object.entries(PLAYLISTS).map(([code, data]) => ({
    code,
    name: data.name,
  }));
  res.json({
    countries,
    remoteUrl: `http://${getLocalIP()}:${PORT}/remote`,
  });
});

// API: Get channels for selected country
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

// Automatically re-check cached playlists every 15 minutes so dead/revived channels update
setInterval(() => {
  for (const countryCode of Object.keys(channelCache)) {
    console.log(`[Scheduled Check] Re-verifying ${countryCode}...`);
    runHealthCheck(countryCode);
  }
}, 15 * 60 * 1000);

// --- Socket.io Remote Pairing Logic ---
function generateRoomCode() {
  let code;
  do {
    code = Math.floor(1000 + Math.random() * 9000).toString();
  } while (tvRooms.has(code));
  return code;
}

io.on("connection", (socket) => {
  // 1. TV creates a 4-digit pairing code
  socket.on("tv-register", () => {
    const code = generateRoomCode();
    tvRooms.set(code, socket.id);
    socket.data.roomCode = code;
    socket.data.role = "tv";
    socket.join(code);
    socket.emit("tv-code", { code });
  });

  // 2. Phone remote connects using the 4-digit code
  socket.on("remote-join", ({ code }) => {
    const cleanCode = String(code || "").trim();
    if (!tvRooms.has(cleanCode)) {
      return socket.emit("remote-error", { message: "Invalid code. Check TV screen." });
    }

    socket.data.roomCode = cleanCode;
    socket.data.role = "remote";
    socket.join(cleanCode);

    socket.emit("remote-paired", { code: cleanCode });
    io.to(tvRooms.get(cleanCode)).emit("tv-remote-status", { connected: true });
  });

  // 3. Forward remote button press to the paired TV
  socket.on("remote-command", ({ code, action }) => {
    const tvSocketId = tvRooms.get(String(code));
    if (tvSocketId) {
      io.to(tvSocketId).emit("tv-command", { action });
    }
  });

  // 4. Clean up on disconnect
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
  const ip = getLocalIP();
  console.log(`\nTV App running at:     http://localhost:${PORT}`);
  console.log(`Phone Remote URL:      http://${ip}:${PORT}/remote\n`);
});