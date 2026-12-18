/**
 * DB Data Migrator — Main Single Page Application Logic
 * Form handling, API integration, and zero-persistence credential management.
 */

(function () {
  "use strict";

  // Volatile cached schemas for validation
  let cachedSourceSchema = null;
  let cachedTargetSchema = null;
  let activeMigrationId = null;

  document.addEventListener("DOMContentLoaded", initApp);

  function initApp() {
    setupEngineToggles();
    setupConnectionTestButtons();
    setupTableRefresher();
    setupValidationButton();
    setupMigrationControls();
  }

  // --------------------------------------------------------------------------
  // Dynamic Engine Field Visibility
  // --------------------------------------------------------------------------

  function setupEngineToggles() {
    const srcEngine = document.getElementById("src-engine");
    const tgtEngine = document.getElementById("tgt-engine");

    const updateVisibility = (engineSelect, containerSelector) => {
      const isSqlite = engineSelect.value === "sqlite";
      const rows = document.querySelectorAll(containerSelector);
      rows.forEach((row) => {
        row.style.display = isSqlite ? "none" : "flex";
      });
    };

    if (srcEngine) {
      srcEngine.addEventListener("change", () => {
        updateVisibility(srcEngine, ".src-network-fields");
        const dbInput = document.getElementById("src-database");
        if (dbInput) {
          dbInput.placeholder = srcEngine.value === "sqlite" ? "path/to/database.db" : "mydb";
        }
      });
      updateVisibility(srcEngine, ".src-network-fields");
    }

    if (tgtEngine) {
      tgtEngine.addEventListener("change", () => {
        updateVisibility(tgtEngine, ".tgt-network-fields");
        const dbInput = document.getElementById("tgt-database");
        if (dbInput) {
          dbInput.placeholder = tgtEngine.value === "sqlite" ? "path/to/database.db" : "target_db";
        }
      });
      updateVisibility(tgtEngine, ".tgt-network-fields");
    }
  }

  // --------------------------------------------------------------------------
  // Connection Parameters Extraction (Zero Storage Persistence)
  // --------------------------------------------------------------------------

  function getSourceConnectionParams() {
    const engine = document.getElementById("src-engine").value;
    const database = document.getElementById("src-database").value.trim();
    const host = document.getElementById("src-host").value.trim() || undefined;
    const portVal = document.getElementById("src-port").value.trim();
    const port = portVal ? parseInt(portVal, 10) : undefined;
    const username = document.getElementById("src-username").value.trim() || undefined;
    const password = document.getElementById("src-password").value || undefined;
    const schema = document.getElementById("src-schema").value.trim() || undefined;

    return {
      engine_type: engine,
      database: database,
      host: engine === "sqlite" ? undefined : host,
      port: engine === "sqlite" ? undefined : port,
      username: engine === "sqlite" ? undefined : username,
      password: engine === "sqlite" ? undefined : password,
      schema_name: schema,
    };
  }

  function getTargetConnectionParams() {
    const engine = document.getElementById("tgt-engine").value;
    const database = document.getElementById("tgt-database").value.trim();
    const host = document.getElementById("tgt-host").value.trim() || undefined;
    const portVal = document.getElementById("tgt-port").value.trim();
    const port = portVal ? parseInt(portVal, 10) : undefined;
    const username = document.getElementById("tgt-username").value.trim() || undefined;
    const password = document.getElementById("tgt-password").value || undefined;
    const schema = document.getElementById("tgt-schema").value.trim() || undefined;

    return {
      engine_type: engine,
      database: database,
      host: engine === "sqlite" ? undefined : host,
      port: engine === "sqlite" ? undefined : port,
      username: engine === "sqlite" ? undefined : username,
      password: engine === "sqlite" ? undefined : password,
      schema_name: schema,
    };
  }

  // --------------------------------------------------------------------------
  // Connection Testing
  // --------------------------------------------------------------------------

  function setupConnectionTestButtons() {
    const btnSrc = document.getElementById("btn-test-src");
    const btnTgt = document.getElementById("btn-test-tgt");

    if (btnSrc) {
      btnSrc.addEventListener("click", async () => {
        const params = getSourceConnectionParams();
        if (!params.database) {
          showFeedback("src-feedback", "Database name or path is required.", false);
          return;
        }
        setButtonLoading(btnSrc, true, "Testing...");
        showFeedback("src-feedback", "Connecting...", null);

        try {
          const res = await fetch("/api/connect", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(params),
          });
          const data = await res.json();
          if (res.ok && data.success) {
            const latency = data.latency_ms !== undefined ? `${data.latency_ms.toFixed(1)} ms` : "OK";
            showFeedback("src-feedback", `Connected (${latency})`, true);
            updateBadge("source-badge", "Connected", "badge-match");
            await loadTables("source");
          } else {
            showFeedback("src-feedback", data.message || "Connection failed.", false);
            updateBadge("source-badge", "Failed", "badge-incompatible");
          }
        } catch (err) {
          showFeedback("src-feedback", `Network error: ${err.message}`, false);
          updateBadge("source-badge", "Error", "badge-incompatible");
        } finally {
          setButtonLoading(btnSrc, false, "Test Connection");
        }
      });
    }

    if (btnTgt) {
      btnTgt.addEventListener("click", async () => {
        const params = getTargetConnectionParams();
        if (!params.database) {
          showFeedback("tgt-feedback", "Database name or path is required.", false);
          return;
        }
        setButtonLoading(btnTgt, true, "Testing...");
        showFeedback("tgt-feedback", "Connecting...", null);

        try {
          const res = await fetch("/api/connect", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(params),
          });
          const data = await res.json();
          if (res.ok && data.success) {
            const latency = data.latency_ms !== undefined ? `${data.latency_ms.toFixed(1)} ms` : "OK";
            showFeedback("tgt-feedback", `Connected (${latency})`, true);
            updateBadge("target-badge", "Connected", "badge-match");
            await loadTables("target");
          } else {
            showFeedback("tgt-feedback", data.message || "Connection failed.", false);
            updateBadge("target-badge", "Failed", "badge-incompatible");
          }
        } catch (err) {
          showFeedback("tgt-feedback", `Network error: ${err.message}`, false);
          updateBadge("target-badge", "Error", "badge-incompatible");
        } finally {
          setButtonLoading(btnTgt, false, "Test Connection");
        }
      });
    }
  }

  // --------------------------------------------------------------------------
  // Table Loading and Schema Inspection
  // --------------------------------------------------------------------------

  async function loadTables(targetType) {
    const isSource = targetType === "source";
    const params = isSource ? getSourceConnectionParams() : getTargetConnectionParams();
    const selectEl = document.getElementById(isSource ? "select-src-table" : "select-tgt-table");

    if (!selectEl || !params.database) return;

    try {
      const res = await fetch("/api/tables", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ connection: params, schema_name: params.schema_name }),
      });
      const data = await res.json();
      if (res.ok) {
        const tables = data.tables || [];
        selectEl.innerHTML = `<option value="">-- Select ${targetType} table (${tables.length}) --</option>`;
        tables.forEach((t) => {
          const opt = document.createElement("option");
          opt.value = t;
          opt.textContent = t;
          selectEl.appendChild(opt);
        });
        checkValidateReadiness();
      }
    } catch (err) {
      console.error(`Failed to load tables for ${targetType}:`, err);
    }
  }

  function setupTableRefresher() {
    const refreshBtn = document.getElementById("btn-load-tables");
    if (refreshBtn) {
      refreshBtn.addEventListener("click", async () => {
        setButtonLoading(refreshBtn, true, "Refreshing...");
        await Promise.all([loadTables("source"), loadTables("target")]);
        setButtonLoading(refreshBtn, false, "Refresh Tables");
      });
    }

    const srcSelect = document.getElementById("select-src-table");
    const tgtSelect = document.getElementById("select-tgt-table");

    if (srcSelect) {
      srcSelect.addEventListener("change", () => {
        if (window.SchemaDiffViewer) window.SchemaDiffViewer.clear();
        checkValidateReadiness();
      });
    }
    if (tgtSelect) {
      tgtSelect.addEventListener("change", () => {
        if (window.SchemaDiffViewer) window.SchemaDiffViewer.clear();
        updateTargetConflictColumns(null);
        checkValidateReadiness();
      });
    }
  }

  function updateTargetConflictColumns(targetSchema) {
    const conflictSelect = document.getElementById("cfg-conflict-column");
    if (!conflictSelect) return;

    const previousVal = conflictSelect.value;
    conflictSelect.innerHTML = '<option value="">-- Auto-detect from Target Primary Key --</option>';

    if (!targetSchema || !targetSchema.columns || targetSchema.columns.length === 0) {
      return;
    }

    const pks = (targetSchema.primary_keys || []).map(k => (k || "").toLowerCase());

    targetSchema.columns.forEach(col => {
      const opt = document.createElement("option");
      opt.value = col.name;
      const isPk = col.is_primary_key || pks.includes((col.name || "").toLowerCase());
      opt.textContent = isPk
        ? `${col.name} (PK - ${col.data_type || col.raw_type || ""})`
        : `${col.name} (${col.data_type || col.raw_type || ""})`;
      if (previousVal && previousVal.toLowerCase() === col.name.toLowerCase()) {
        opt.selected = true;
      }
      conflictSelect.appendChild(opt);
    });
  }

  function checkValidateReadiness() {
    const srcTable = document.getElementById("select-src-table")?.value;
    const tgtTable = document.getElementById("select-tgt-table")?.value;
    const validateBtn = document.getElementById("btn-validate-schema");

    if (validateBtn) {
      validateBtn.disabled = !srcTable || !tgtTable;
    }
  }

  // --------------------------------------------------------------------------
  // Schema Validation & Interactive Mapping
  // --------------------------------------------------------------------------

  function setupValidationButton() {
    const validateBtn = document.getElementById("btn-validate-schema");
    if (!validateBtn) return;

    async function executeValidation(customMapping) {
      if (!cachedSourceSchema || !cachedTargetSchema) return;

      const mapping = customMapping !== undefined
        ? customMapping
        : (window.SchemaDiffViewer ? window.SchemaDiffViewer.getColumnMapping() : {});

      try {
        const valRes = await fetch("/api/validate", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            source_schema: cachedSourceSchema,
            target_schema: cachedTargetSchema,
            column_mapping: mapping,
          }),
        });
        const valData = await valRes.json();
        const report = valData.report || valData;

        if (window.SchemaDiffViewer) {
          window.SchemaDiffViewer.render(
            report,
            cachedTargetSchema.columns || [],
            (updatedMapping) => {
              executeValidation(updatedMapping);
            }
          );
        }

        // Enable or warn start migration
        const startBtn = document.getElementById("btn-start-migration");
        if (startBtn) {
          startBtn.disabled = Boolean(report.has_blocking_errors);
        }
      } catch (err) {
        console.error("Re-validation failed:", err);
      }
    }

    validateBtn.addEventListener("click", async () => {
      const srcTable = document.getElementById("select-src-table").value;
      const tgtTable = document.getElementById("select-tgt-table").value;

      if (!srcTable || !tgtTable) return;

      setButtonLoading(validateBtn, true, "Validating...");

      try {
        // Fetch source schema
        const srcParams = getSourceConnectionParams();
        const srcRes = await fetch("/api/schema", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            connection: srcParams,
            table_name: srcTable,
            schema_name: srcParams.schema_name,
          }),
        });
        const srcData = await srcRes.json();
        cachedSourceSchema = srcData.schema || srcData;

        // Fetch target schema
        const tgtParams = getTargetConnectionParams();
        const tgtRes = await fetch("/api/schema", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            connection: tgtParams,
            table_name: tgtTable,
            schema_name: tgtParams.schema_name,
          }),
        });
        const tgtData = await tgtRes.json();
        cachedTargetSchema = tgtData.schema || tgtData;

        // Update conflict key selector with target schema columns
        updateTargetConflictColumns(cachedTargetSchema);

        // Run validation
        await executeValidation();
      } catch (err) {
        console.error("Schema validation failed:", err);
        alert(`Validation error: ${err.message}`);
      } finally {
        setButtonLoading(validateBtn, false, "Validate Compatibility");
      }
    });
  }

  // --------------------------------------------------------------------------
  // Migration Controls & Execution
  // --------------------------------------------------------------------------

  function setupMigrationControls() {
    const startBtn = document.getElementById("btn-start-migration");
    const cancelBtn = document.getElementById("btn-cancel-migration");

    if (startBtn) {
      startBtn.addEventListener("click", async () => {
        const srcParams = getSourceConnectionParams();
        const tgtParams = getTargetConnectionParams();
        const srcTable = document.getElementById("select-src-table").value;
        const tgtTable = document.getElementById("select-tgt-table").value;
        const customQuery = document.getElementById("cfg-custom-query").value.trim() || undefined;

        if (!srcParams.database || !tgtParams.database) {
          alert("Please configure both Source and Target database connections.");
          return;
        }

        if (!tgtTable) {
          alert("Target table is required.");
          return;
        }

        if (!srcTable && !customQuery) {
          alert("Either a Source Table or a Custom SQL Extraction Query must be specified.");
          return;
        }

        const chunkSize = parseInt(document.getElementById("cfg-chunk-size").value, 10) || 10000;
        const dateCol = document.getElementById("cfg-date-col").value.trim() || undefined;
        const dateFrom = document.getElementById("cfg-date-from").value || undefined;
        const dateTo = document.getElementById("cfg-date-to").value || undefined;
        const truncate = document.getElementById("cfg-truncate").checked;
        const stopOnError = document.getElementById("cfg-stop-on-error").checked;
        const conflictStrategy = document.getElementById("cfg-conflict-strategy")?.value || "append";
        const conflictColVal = document.getElementById("cfg-conflict-column")?.value?.trim();
        const conflictCols = conflictColVal ? [conflictColVal] : [];

        // Collect interactive column mappings from SchemaDiffViewer
        const activeMapping = window.SchemaDiffViewer
          ? window.SchemaDiffViewer.getColumnMapping()
          : {};

        const config = {
          source_connection: srcParams,
          target_connection: tgtParams,
          source_table: srcTable || undefined,
          target_table: tgtTable,
          custom_query: customQuery,
          date_column: dateCol,
          date_from: dateFrom,
          date_to: dateTo,
          column_mapping: activeMapping,
          chunk_size: chunkSize,
          truncate_target: truncate,
          stop_on_error: stopOnError,
          conflict_strategy: conflictStrategy,
          conflict_columns: conflictCols,
        };

        setButtonLoading(startBtn, true, "Starting...");

        try {
          const res = await fetch("/api/migrate", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(config),
          });
          const data = await res.json();
          if (res.ok && data.migration_id) {
            activeMigrationId = data.migration_id;
            if (window.TelemetryMonitor) {
              window.TelemetryMonitor.start(data.migration_id);
              window.TelemetryMonitor.setMigrationControlsActive(true);
            }
          } else {
            alert(`Failed to start migration: ${data.message || JSON.stringify(data)}`);
            setButtonLoading(startBtn, false, "Start Migration");
          }
        } catch (err) {
          alert(`Network error starting migration: ${err.message}`);
          setButtonLoading(startBtn, false, "Start Migration");
        }
      });
    }

    if (cancelBtn) {
      cancelBtn.addEventListener("click", async () => {
        if (!activeMigrationId) return;

        if (!confirm("Are you sure you want to cancel the active migration pipeline?")) {
          return;
        }

        setButtonLoading(cancelBtn, true, "Cancelling...");

        try {
          const res = await fetch("/api/cancel", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ migration_id: activeMigrationId }),
          });
          const data = await res.json();
          if (window.TelemetryMonitor) {
            window.TelemetryMonitor.appendLog("WARN", `Cancellation requested for job ${activeMigrationId}`);
          }
        } catch (err) {
          console.error("Failed to cancel migration:", err);
        } finally {
          setButtonLoading(cancelBtn, false, "Cancel Migration");
        }
      });
    }
  }

  // --------------------------------------------------------------------------
  // Helpers
  // --------------------------------------------------------------------------

  function showFeedback(elementId, message, isSuccess) {
    const el = document.getElementById(elementId);
    if (!el) return;
    el.textContent = message;
    el.className = "conn-feedback";
    if (isSuccess === true) el.classList.add("success");
    if (isSuccess === false) el.classList.add("error");
  }

  function updateBadge(badgeId, text, className) {
    const badge = document.getElementById(badgeId);
    if (!badge) return;
    badge.textContent = text;
    badge.className = `badge ${className}`;
  }

  function setButtonLoading(btn, isLoading, text) {
    if (!btn) return;
    btn.disabled = isLoading;
    if (text) {
      // Preserve SVG icon if present
      const svg = btn.querySelector("svg");
      btn.textContent = "";
      if (svg) btn.appendChild(svg);
      btn.append(isLoading ? ` ${text}` : ` ${text}`);
    }
  }
})();
