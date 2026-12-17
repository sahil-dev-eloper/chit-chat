const POLL_INTERVAL_MS = 1500;
const HEALTH_INTERVAL_MS = 5000;
const SESSION_ID_KEY = "kafkaChat.sessionId";
const SESSION_NAME_KEY = "kafkaChat.senderName";
const DEFAULT_TITLE = "Chit Chat \u2014 Spring Boot & Apache Kafka";

const AVATAR_PALETTE = [
  "#6366f1", "#0ea5e9", "#10b981", "#f59e0b",
  "#ec4899", "#8b5cf6", "#14b8a6", "#f97316"
];

const nameModal = document.getElementById("nameModal");
const joinForm = document.getElementById("joinForm");
const joinNameInput = document.getElementById("joinNameInput");

const myAvatar = document.getElementById("myAvatar");
const identityDisplay = document.getElementById("identityDisplay");
const currentNameLabel = document.getElementById("currentNameLabel");
const personTag = document.getElementById("personTag");
const changeNameBtn = document.getElementById("changeNameBtn");
const renameForm = document.getElementById("renameForm");
const renameInput = document.getElementById("renameInput");
const cancelRenameBtn = document.getElementById("cancelRenameBtn");

const chatFeed = document.getElementById("chatFeed");
const emptyState = document.getElementById("emptyState");
const newMsgBtn = document.getElementById("newMsgBtn");
const chatForm = document.getElementById("chatForm");
const messageInput = document.getElementById("messageInput");
const sendBtn = document.getElementById("sendBtn");
const messageCount = document.getElementById("messageCount");
const healthPill = document.getElementById("healthPill");
const healthText = document.getElementById("healthText");
const togglePollBtn = document.getElementById("togglePollBtn");
const refreshBtn = document.getElementById("refreshBtn");
const lastSyncEl = document.getElementById("lastSync");
const roundTripEl = document.getElementById("roundTrip");
const errorBanner = document.getElementById("errorBanner");

let mySessionId = "";
let myName = "";
let autoPoll = true;
let pollTimer = null;
let lastMessages = [];
let lastRenderedSignature = "";
let hasInitializedFeed = false;
let seenCount = 0;
let unreadWhileHidden = 0;
let pendingSent = null;

function createSessionId() {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `tab-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

function shortTag(id) {
  return `#${String(id || "").replace(/-/g, "").slice(0, 4).toUpperCase() || "EXT"}`;
}

function colorForIdentity(key) {
  let hash = 0;
  const str = String(key || "anon");
  for (let i = 0; i < str.length; i += 1) {
    hash = ((hash << 5) - hash + str.charCodeAt(i)) | 0;
  }
  return AVATAR_PALETTE[Math.abs(hash) % AVATAR_PALETTE.length];
}

function initials(name) {
  const clean = (name || "?").trim();
  return clean ? clean.slice(0, 2).toUpperCase() : "?";
}

function updateIdentityHeader() {
  currentNameLabel.textContent = myName || "--";
  personTag.textContent = shortTag(mySessionId);
  myAvatar.textContent = initials(myName);
  myAvatar.style.background = colorForIdentity(mySessionId);
}

function initSessionIdentity() {
  // Remove legacy localStorage key so identity never leaks across closed tabs
  localStorage.removeItem("kafkaChat.sender");

  let existingId = sessionStorage.getItem(SESSION_ID_KEY);
  if (!existingId) {
    existingId = createSessionId();
    sessionStorage.setItem(SESSION_ID_KEY, existingId);
  }
  mySessionId = existingId;

  const existingName = (sessionStorage.getItem(SESSION_NAME_KEY) || "").trim();
  if (existingName) {
    myName = existingName;
    updateIdentityHeader();
    nameModal.classList.add("hidden");
  } else {
    updateIdentityHeader();
    nameModal.classList.remove("hidden");
    setTimeout(() => joinNameInput.focus(), 0);
  }
}

function setSessionName(newName) {
  const trimmed = newName.trim();
  if (!trimmed) return false;
  myName = trimmed;
  sessionStorage.setItem(SESSION_NAME_KEY, myName);
  updateIdentityHeader();
  lastRenderedSignature = "";
  renderMessages(lastMessages);
  return true;
}

function showError(msg) {
  errorBanner.textContent = msg;
  errorBanner.classList.remove("hidden");
}

function clearError() {
  errorBanner.textContent = "";
  errorBanner.classList.add("hidden");
}

function formatTimeLabel(isoOrRaw) {
  if (!isoOrRaw) return "";
  const parsed = new Date(isoOrRaw);
  if (Number.isNaN(parsed.getTime())) {
    return String(isoOrRaw);
  }
  return parsed.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function localIsoTimestamp() {
  const now = new Date();
  const pad = (n) => String(n).padStart(2, "0");
  return `${now.getFullYear()}-${pad(now.getMonth() + 1)}-${pad(now.getDate())}T${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}`;
}

function isNearBottom() {
  return chatFeed.scrollHeight - chatFeed.scrollTop - chatFeed.clientHeight < 80;
}

function clearHiddenNotifications() {
  if (!document.hidden && unreadWhileHidden > 0) {
    unreadWhileHidden = 0;
    document.title = DEFAULT_TITLE;
  }
}

function handleIncomingNotifications(messages) {
  if (!hasInitializedFeed) {
    hasInitializedFeed = true;
    seenCount = messages.length;
    return;
  }

  if (messages.length <= seenCount) {
    seenCount = messages.length;
    return;
  }

  const newlyArrived = messages.slice(seenCount);
  seenCount = messages.length;

  const fromOthers = newlyArrived.filter((m) => !m.senderId || m.senderId !== mySessionId);
  if (fromOthers.length === 0) {
    return;
  }

  const latestOther = fromOthers[fromOthers.length - 1];
  const senderLabel = latestOther.sender || "Someone";

  if (document.hidden) {
    unreadWhileHidden += fromOthers.length;
    document.title = `(${unreadWhileHidden}) New message from ${senderLabel} \u2014 Chit Chat`;
  }

  if (!isNearBottom()) {
    newMsgBtn.textContent = `\u2193 New message from ${senderLabel}`;
    newMsgBtn.classList.remove("hidden");
  }
}

function renderMessages(messages) {
  lastMessages = messages;
  const count = Array.isArray(messages) ? messages.length : 0;
  messageCount.textContent = `${count} ${count === 1 ? "message" : "messages"}`;

  if (pendingSent) {
    const matched = messages.some(
      (m) =>
        m.senderId === pendingSent.senderId &&
        m.sender === pendingSent.sender &&
        m.content === pendingSent.content &&
        m.time === pendingSent.time
    );
    if (matched) {
      const e2eMs = Math.round(performance.now() - pendingSent.startedAt);
      roundTripEl.textContent = `POST ${pendingSent.postMs} ms · Consumed ${e2eMs} ms`;
      pendingSent = null;
    }
  }

  // Track latest display name per person (senderId)
  const latestNameById = new Map();
  for (const m of messages) {
    if (m.senderId && m.sender) {
      latestNameById.set(m.senderId, m.sender);
    }
  }
  if (mySessionId && myName) {
    latestNameById.set(mySessionId, myName);
  }

  const signature = JSON.stringify({ mySessionId, myName, messages });
  if (signature === lastRenderedSignature) {
    return;
  }

  const wasNearBottom = isNearBottom();
  lastRenderedSignature = signature;

  chatFeed.innerHTML = "";
  if (count === 0) {
    chatFeed.appendChild(emptyState);
    newMsgBtn.classList.add("hidden");
    return;
  }

  const fragment = document.createDocumentFragment();
  for (const msg of messages) {
    const msgId = msg.senderId || "";
    const isMine = Boolean(msgId && msgId === mySessionId);
    const sentAs = msg.sender || "Anonymous";
    const displayName = (msgId && latestNameById.get(msgId)) || sentAs;
    const identityKey = msgId || sentAs;

    const row = document.createElement("div");
    row.className = `msg-row ${isMine ? "mine" : "theirs"}`;

    const avatar = document.createElement("div");
    avatar.className = "avatar";
    avatar.textContent = initials(displayName);
    avatar.style.background = colorForIdentity(identityKey);

    const bubble = document.createElement("div");
    bubble.className = "bubble";

    const meta = document.createElement("div");
    meta.className = "bubble-meta";

    const senderWrap = document.createElement("span");
    senderWrap.className = "sender-wrap";

    const nameEl = document.createElement("span");
    nameEl.className = "sender-name";
    nameEl.textContent = displayName;
    senderWrap.appendChild(nameEl);

    if (msgId) {
      const tagEl = document.createElement("span");
      tagEl.className = "sender-tag";
      tagEl.textContent = shortTag(msgId);
      senderWrap.appendChild(tagEl);
    }

    if (msgId && sentAs !== displayName) {
      const renamedEl = document.createElement("span");
      renamedEl.className = "renamed-note";
      renamedEl.textContent = `(sent as ${sentAs})`;
      senderWrap.appendChild(renamedEl);
    }

    const timeEl = document.createElement("span");
    timeEl.textContent = formatTimeLabel(msg.time);
    timeEl.title = msg.time || "";

    meta.append(senderWrap, timeEl);

    const textEl = document.createElement("p");
    textEl.className = "bubble-text";
    textEl.textContent = msg.content || "";

    bubble.append(meta, textEl);
    row.append(avatar, bubble);
    fragment.appendChild(row);
  }

  chatFeed.appendChild(fragment);
  if (wasNearBottom) {
    chatFeed.scrollTop = chatFeed.scrollHeight;
    newMsgBtn.classList.add("hidden");
  }
}

async function fetchMessages() {
  try {
    const res = await fetch("/api/message", { cache: "no-store" });
    if (!res.ok) {
      throw new Error(`GET /api/message returned HTTP ${res.status}`);
    }
    const data = await res.json();
    const list = Array.isArray(data) ? data : [];
    handleIncomingNotifications(list);
    renderMessages(list);
    lastSyncEl.textContent = new Date().toLocaleTimeString();
    clearError();
  } catch (err) {
    showError(`Unable to fetch messages: ${err.message}`);
  }
}

async function checkHealth() {
  try {
    const res = await fetch("/actuator/health", { cache: "no-store" });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();
    const isUp = data.status === "UP";
    healthPill.className = `status-pill ${isUp ? "status-up" : "status-down"}`;
    healthText.textContent = isUp ? "Connected · UP" : `Status: ${data.status}`;
  } catch {
    healthPill.className = "status-pill status-down";
    healthText.textContent = "Disconnected";
  }
}

async function sendMessage(event) {
  event.preventDefault();
  if (!myName) {
    nameModal.classList.remove("hidden");
    joinNameInput.focus();
    return;
  }

  const content = messageInput.value.trim();
  if (!content) return;

  const payload = {
    senderId: mySessionId,
    sender: myName,
    content,
    time: localIsoTimestamp()
  };

  sendBtn.disabled = true;
  const startedAt = performance.now();

  try {
    const res = await fetch("/api/message", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload)
    });
    if (!res.ok) {
      throw new Error(`POST /api/message returned HTTP ${res.status}`);
    }
    const postMs = Math.round(performance.now() - startedAt);
    pendingSent = { ...payload, startedAt, postMs };
    roundTripEl.textContent = `POST ${postMs} ms · Waiting for Kafka...`;

    messageInput.value = "";
    autoResizeTextarea();
    clearError();

    setTimeout(fetchMessages, 150);
  } catch (err) {
    showError(`Failed to send message: ${err.message}`);
  } finally {
    sendBtn.disabled = false;
    messageInput.focus();
  }
}

function autoResizeTextarea() {
  messageInput.style.height = "auto";
  messageInput.style.height = `${Math.min(messageInput.scrollHeight, 120)}px`;
}

function openRenameForm() {
  renameInput.value = myName;
  identityDisplay.classList.add("hidden");
  renameForm.classList.remove("hidden");
  renameInput.focus();
  renameInput.select();
}

function closeRenameForm() {
  renameForm.classList.add("hidden");
  identityDisplay.classList.remove("hidden");
}

function startPolling() {
  stopPolling();
  if (autoPoll) {
    pollTimer = setInterval(fetchMessages, POLL_INTERVAL_MS);
  }
}

function stopPolling() {
  if (pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
  }
}

joinForm.addEventListener("submit", (e) => {
  e.preventDefault();
  if (setSessionName(joinNameInput.value)) {
    nameModal.classList.add("hidden");
    messageInput.focus();
  }
});

changeNameBtn.addEventListener("click", openRenameForm);
cancelRenameBtn.addEventListener("click", closeRenameForm);

renameForm.addEventListener("submit", (e) => {
  e.preventDefault();
  if (setSessionName(renameInput.value)) {
    closeRenameForm();
    messageInput.focus();
  }
});

chatFeed.addEventListener("scroll", () => {
  if (isNearBottom()) {
    newMsgBtn.classList.add("hidden");
  }
});

newMsgBtn.addEventListener("click", () => {
  chatFeed.scrollTop = chatFeed.scrollHeight;
  newMsgBtn.classList.add("hidden");
});

togglePollBtn.addEventListener("click", () => {
  autoPoll = !autoPoll;
  togglePollBtn.textContent = autoPoll ? "Live: ON" : "Live: PAUSED";
  startPolling();
});

refreshBtn.addEventListener("click", () => {
  fetchMessages();
  checkHealth();
});

chatForm.addEventListener("submit", sendMessage);

messageInput.addEventListener("input", autoResizeTextarea);
messageInput.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.shiftKey) {
    e.preventDefault();
    chatForm.requestSubmit();
  }
});

document.addEventListener("visibilitychange", clearHiddenNotifications);
window.addEventListener("focus", clearHiddenNotifications);

initSessionIdentity();
checkHealth();
fetchMessages();
startPolling();
setInterval(checkHealth, HEALTH_INTERVAL_MS);
