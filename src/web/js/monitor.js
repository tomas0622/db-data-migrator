/**
 * DB Data Migrator — Real-Time Telemetry Monitor
 * Manages Server-Sent Events (SSE) stream, telemetry counters, and live log terminal.
 */

(function (window) {
  "use strict";

  function formatTime(seconds) {
    if (seconds === null || seconds === undefined || isNaN(seconds) || seconds < 0) {
      return "--:--";
    }
    const mins = Math.floor(seconds / 60);
    const secs = Math.floor(seconds % 60);
    return String(mins).padStart(2, "0") + ":" + String(secs).padStart(2, "0");
  }

  function formatNumber(num) {
    if (num === null || num === undefined || isNaN(num)) return "0";
    return Number(num).toLocaleString();
  }

  const TelemetryMonitor = {
    eventSource: null,
    pollTimer: null,
    activeMigrationId: null,

    /**
     * Start monitoring a migration job via SSE.
     */
    start: function (migrationId) {
      this.stop();
      this.activeMigrationId = migrationId;

      this.updateStatusBadge("RUNNING");
      this.appendLog("INFO", `Connected to telemetry stream for job ${migrationId}`);

      const streamUrl = `/api/stream/${encodeURIComponent(migrationId)}`;

      if (typeof window.EventSource !== "undefined") {
        try {
          this.eventSource = new EventSource(streamUrl);

          const handleEvent = (event) => {
            try {
              const data = JSON.parse(event.data);
              this.updateUI(data);
            } catch (err) {
              // Ignore non-JSON ping/keepalive chunks
            }
          };

          this.eventSource.addEventListener("progress", handleEvent);
          this.eventSource.addEventListener("log", handleEvent);
          this.eventSource.addEventListener("completed", (e) => {
            handleEvent(e);
            this.handleCompletion("COMPLETED");
          });
          this.eventSource.addEventListener("cancelled", (e) => {
            handleEvent(e);
            this.handleCompletion("CANCELLED");
          });
          this.eventSource.addEventListener("error", (e) => {
            if (e.data) {
              handleEvent(e);
            }
            // If stream closed cleanly or failed, poll once to confirm
            this.pollStatus(migrationId);
          });

          this.eventSource.onmessage = handleEvent;

          this.eventSource.onerror = () => {
            // If SSE drops, fallback to status polling
            if (this.eventSource && this.eventSource.readyState === EventSource.CLOSED) {
              this.startPolling(migrationId);
            }
          };
          return;
        } catch (err) {
          console.warn("EventSource initialization failed, using status polling fallback.", err);
        }
      }

      // Fallback: Polling
      this.startPolling(migrationId);
    },

    /**
     * Fallback status polling when SSE is closed or unavailable.
     */
    startPolling: function (migrationId) {
      if (this.pollTimer) clearInterval(this.pollTimer);
      this.pollTimer = setInterval(() => {
        this.pollStatus(migrationId);
      }, 750);
    },

    pollStatus: function (migrationId) {
      fetch(`/api/status/${encodeURIComponent(migrationId)}`)
        .then((res) => {
          if (!res.ok) throw new Error("Status endpoint error");
          return res.json();
        })
        .then((data) => {
          this.updateUI(data);
          const st = (data.status || "").toUpperCase();
          if (["COMPLETED", "CANCELLED", "FAILED"].includes(st)) {
            this.handleCompletion(st);
          }
        })
        .catch(() => {});
    },

    /**
     * Stop active event streams and timers.
     */
    stop: function () {
      if (this.eventSource) {
        this.eventSource.close();
        this.eventSource = null;
      }
      if (this.pollTimer) {
        clearInterval(this.pollTimer);
        this.pollTimer = null;
      }
    },

    handleCompletion: function (status) {
      this.stop();
      this.updateStatusBadge(status);
      this.setMigrationControlsActive(false);

      if (status === "COMPLETED") {
        this.appendLog("INFO", "Migration job completed successfully.");
      } else if (status === "CANCELLED") {
        this.appendLog("WARN", "Migration job was cancelled by user.");
      } else {
        this.appendLog("ERROR", "Migration job failed with errors.");
      }
    },

    /**
     * Update dashboard metric values.
     */
    updateUI: function (event) {
      if (!event) return;

      const pct = Math.min(100, Math.max(0, event.percentage || 0));
      const fillEl = document.getElementById("progress-fill");
      const pctEl = document.getElementById("progress-percentage");
      const ratioEl = document.getElementById("progress-ratio");
      const speedEl = document.getElementById("metric-speed");
      const migratedEl = document.getElementById("metric-migrated");
      const elapsedEl = document.getElementById("metric-elapsed");
      const etaEl = document.getElementById("metric-eta");

      if (fillEl) fillEl.style.width = pct.toFixed(1) + "%";
      if (pctEl) pctEl.textContent = pct.toFixed(1) + "%";

      if (ratioEl) {
        const mig = formatNumber(event.rows_migrated || 0);
        const tot = event.total_rows !== null && event.total_rows !== undefined
          ? formatNumber(event.total_rows)
          : "--";
        ratioEl.textContent = `${mig} / ${tot} rows`;
      }

      if (speedEl) {
        const speed = Math.round(event.rows_per_second || 0);
        speedEl.innerHTML = `${formatNumber(speed)} <span class="metric-unit">rows/sec</span>`;
      }

      if (migratedEl) {
        migratedEl.textContent = formatNumber(event.rows_migrated || 0);
      }

      if (elapsedEl) {
        elapsedEl.textContent = formatTime(event.elapsed_seconds);
      }

      if (etaEl) {
        etaEl.textContent = formatTime(event.estimated_remaining_seconds);
      }

      if (event.status) {
        this.updateStatusBadge(event.status);
      }

      if (event.log_message) {
        this.appendLog(event.log_level || "INFO", event.log_message, event.timestamp);
      }
    },

    /**
     * Update top-level status badge.
     */
    updateStatusBadge: function (status) {
      const badge = document.getElementById("migration-status-badge");
      if (!badge) return;

      const st = (status || "").toUpperCase();
      badge.textContent = st;
      badge.className = "badge";

      switch (st) {
        case "RUNNING":
        case "STARTING":
          badge.classList.add("badge-compatible");
          break;
        case "COMPLETED":
          badge.classList.add("badge-match");
          break;
        case "CANCELLED":
          badge.classList.add("badge-warning");
          break;
        case "FAILED":
          badge.classList.add("badge-incompatible");
          break;
        default:
          badge.classList.add("badge-neutral");
      }
    },

    /**
     * Append message to terminal log.
     */
    appendLog: function (level, message, timestamp) {
      const logBody = document.getElementById("terminal-log-output");
      if (!logBody) return;

      const timeStr = timestamp
        ? new Date(timestamp).toLocaleTimeString()
        : new Date().toLocaleTimeString();

      const entry = document.createElement("div");
      const lvl = (level || "INFO").toUpperCase();
      entry.className = `log-entry log-${lvl.toLowerCase() === "warn" ? "warn" : lvl.toLowerCase() === "error" ? "error" : "info"}`;

      const safeMsg = String(message)
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;");

      entry.innerHTML = `<span class="log-time">[${timeStr}]</span> [${lvl}] ${safeMsg}`;
      logBody.appendChild(entry);

      const autoscroll = document.getElementById("terminal-autoscroll");
      if (autoscroll && autoscroll.checked) {
        logBody.scrollTop = logBody.scrollHeight;
      }
    },

    setMigrationControlsActive: function (isRunning) {
      const startBtn = document.getElementById("btn-start-migration");
      const cancelBtn = document.getElementById("btn-cancel-migration");
      if (startBtn) startBtn.disabled = isRunning;
      if (cancelBtn) cancelBtn.disabled = !isRunning;
    }
  };

  // Clear log listener
  document.addEventListener("DOMContentLoaded", function () {
    const clearBtn = document.getElementById("btn-clear-logs");
    if (clearBtn) {
      clearBtn.addEventListener("click", function () {
        const logBody = document.getElementById("terminal-log-output");
        if (logBody) logBody.innerHTML = "";
      });
    }
  });

  window.TelemetryMonitor = TelemetryMonitor;
})(window);
