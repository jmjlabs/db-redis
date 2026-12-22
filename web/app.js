(function () {
  const badge = document.getElementById("wasmStatus");
  const term = document.getElementById("terminalOut");
  const clockSpan = document.getElementById("clockSpan");
  const aofBadge = document.getElementById("aofBadge");
  const keysBody = document.getElementById("keysBody");
  const protoEl = document.getElementById("protoMode");
  const viewEl = document.getElementById("panelView");
  const cmdEl = document.getElementById("cmdInput");
  let lastRes = null;

  const presets = {
    zset: 'ZADD latency:p99 4.2 "net-echo" 1.8 "db-redis" 7.5 "net-proxy"\nZSCORE latency:p99 "db-redis"\nZRANGE latency:p99 0 -1 WITHSCORES',
    tx: 'MULTI\nINCR stats:commits\nLPUSH queue:events "evt-1" "evt-2"\nLRANGE queue:events 0 -1\nEXEC',
    ttl: 'SET otp:login "884120" PX 5000\nPTTL otp:login\nGET otp:login'
  };

  document.querySelectorAll("[data-preset]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const s = presets[btn.dataset.preset];
      if (!s) return;
      cmdEl.value = s;
      send("0", false);
    });
  });

  document.querySelectorAll("[data-action]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const act = btn.dataset.action;
      if (act === "adv5000") {
        cmdEl.value = "PTTL session:admin\nPTTL otp:login\nDBSIZE";
        send("5000", false);
      } else if (act === "reset") {
        send("0", true);
      }
    });
  });

  viewEl.addEventListener("change", render);
  protoEl.addEventListener("change", () => send("0", false));
  document.getElementById("execBtn").addEventListener("click", () => send("0", false));

  function send(advMs, resetFlag) {
    if (typeof window.jmjDemoDispatch !== "function") return;
    lastRes = JSON.parse(window.jmjDemoDispatch(JSON.stringify({
      script: cmdEl.value,
      proto: protoEl.value,
      advance_ms: advMs,
      reset: resetFlag ? "true" : "false"
    })));
    render();
  }

  function render() {
    if (!lastRes) return;
    if (!lastRes.ok) {
      term.textContent = "RedisException:\n  " + lastRes.error;
      return;
    }
    clockSpan.textContent = lastRes.now_offset_ms;
    aofBadge.textContent = "AOF: " + lastRes.aof_bytes + " B";
    document.getElementById("mKeys").textContent = lastRes.key_count;
    document.getElementById("mAof").textContent = lastRes.aof_bytes + " B";

    term.textContent = viewEl.value === "aof"
      ? (lastRes.aof_log || "(AOF empty)")
      : (lastRes.output || "(no commands)");

    keysBody.innerHTML = "";
    (lastRes.keys || []).forEach((k) => {
      const tr = document.createElement("tr");
      tr.innerHTML =
        "<td>" + k.key + "</td>" +
        "<td>" + k.type + "</td>" +
        "<td>" + (k.ttl_ms < 0 ? "persistent" : (k.ttl_ms + "ms")) + "</td>" +
        "<td>" + k.preview + "</td>";
      keysBody.appendChild(tr);
    });
  }

  try {
    if (typeof main === "function") {
      main([]);
    }
    badge.textContent = "TeaVM Java AOT Active";
    badge.classList.add("ready");
    send("0", false);
  } catch (err) {
    badge.textContent = "TeaVM Boot Error";
    term.textContent = "Failed to initialize teavm.js: " + err.message;
  }
})();
