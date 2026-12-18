/**
 * DB Data Migrator — Schema Diff & Compatibility Matrix Viewer
 * Renders column-by-column diffs and validation risk status badges.
 * Supports interactive column mapping overrides.
 */

(function (window) {
  "use strict";

  let currentMapping = {};
  let currentTargetColumns = [];
  let currentOnMappingChange = null;

  const SchemaDiffViewer = {
    /**
     * Map diff status to CSS badge class.
     */
    getStatusBadgeClass: function (status) {
      const s = (status || "").toUpperCase();
      switch (s) {
        case "MATCH":
          return "badge-match";
        case "COMPATIBLE":
          return "badge-compatible";
        case "WARNING_TRUNCATION":
          return "badge-truncation";
        case "MISSING_IN_TARGET":
        case "MISSING_IN_SOURCE":
        case "MISSING":
          return "badge-missing";
        case "INCOMPATIBLE":
        case "BLOCKING":
          return "badge-incompatible";
        default:
          return "badge-neutral";
      }
    },

    /**
     * Get active custom column mapping dictionary { source_name: target_name }.
     */
    getColumnMapping: function () {
      return { ...currentMapping };
    },

    /**
     * Set active custom column mapping.
     */
    setColumnMapping: function (mapping) {
      currentMapping = mapping ? { ...mapping } : {};
    },

    /**
     * Clear diff table back to initial placeholder state.
     */
    clear: function () {
      currentMapping = {};
      currentTargetColumns = [];
      currentOnMappingChange = null;
      const tbody = document.getElementById("schema-diff-tbody");
      const banner = document.getElementById("validation-banner");
      if (tbody) {
        tbody.innerHTML = `
          <tr>
            <td colspan="6" class="text-center text-muted">Select source and target tables, then click "Validate Compatibility".</td>
          </tr>
        `;
      }
      if (banner) {
        banner.classList.add("hidden");
      }
    },

    /**
     * Render validation report diff rows and status banner.
     * @param {Object} report - ValidationReport from /api/validate
     * @param {Array} targetColumns - Optional array of ColumnMeta from target schema
     * @param {Function} onMappingChange - Callback fired when user changes a mapping dropdown
     */
    render: function (report, targetColumns, onMappingChange) {
      const tbody = document.getElementById("schema-diff-tbody");
      const banner = document.getElementById("validation-banner");
      const bannerSummary = document.getElementById("banner-summary-text");
      const bannerCounts = document.getElementById("banner-counts");

      if (targetColumns && Array.isArray(targetColumns)) {
        currentTargetColumns = targetColumns;
      }
      if (typeof onMappingChange === "function") {
        currentOnMappingChange = onMappingChange;
      }

      if (!tbody) return;

      tbody.innerHTML = "";

      if (!report || !report.diffs || report.diffs.length === 0) {
        tbody.innerHTML = `
          <tr>
            <td colspan="6" class="text-center text-muted">No column diffs found or table is empty.</td>
          </tr>
        `;
        if (banner) banner.classList.add("hidden");
        return;
      }

      // Update validation banner
      if (banner && bannerSummary && bannerCounts) {
        banner.className = "validation-banner";
        if (report.has_blocking_errors) {
          banner.classList.add("invalid");
          bannerSummary.textContent = "Blocking Validation Errors Detected: " + (report.summary || "Incompatible schemas.");
        } else if (report.has_warnings) {
          banner.classList.add("warning");
          bannerSummary.textContent = "Compatibility Warnings: " + (report.summary || "Potential truncation risks.");
        } else {
          banner.classList.add("valid");
          bannerSummary.textContent = "Schemas Fully Compatible: " + (report.summary || "Ready for migration.");
        }

        bannerCounts.textContent = `Source Cols: ${report.total_columns_source || 0} | Target Cols: ${report.total_columns_target || 0} | Matched: ${report.matched_columns || 0}`;
        banner.classList.remove("hidden");
      }

      // Populate table rows
      report.diffs.forEach(function (diff) {
        const tr = document.createElement("tr");

        const badgeClass = SchemaDiffViewer.getStatusBadgeClass(diff.status);
        const sourceName = diff.source_name || "-";
        const sourceType = diff.source_type ? `<span class="code-pill">${escapeHtml(diff.source_type)}</span>` : "-";
        const targetName = diff.target_name || "";
        const targetType = diff.target_type ? `<span class="code-pill">${escapeHtml(diff.target_type)}</span>` : "-";
        const risk = diff.risk_level ? `[${escapeHtml(diff.risk_level)}] ` : "";
        const message = escapeHtml(diff.message || "");

        // Build interactive target column mapping selector
        let targetColHtml = "";
        if (sourceName !== "-" && currentTargetColumns.length > 0) {
          const effectiveTarget = currentMapping[sourceName] !== undefined
            ? currentMapping[sourceName]
            : targetName;

          const isMapped = Boolean(effectiveTarget);
          const isCustomMapped = Boolean(currentMapping[sourceName] && currentMapping[sourceName] !== sourceName);

          let optionsHtml = `<option value="" ${!isMapped ? "selected" : ""}>-- Do not map / Ignore --</option>`;
          currentTargetColumns.forEach(function (col) {
            const isSelected = effectiveTarget && effectiveTarget.toLowerCase() === col.name.toLowerCase();
            const typeStr = col.data_type || col.raw_type || "";
            optionsHtml += `<option value="${escapeHtml(col.name)}" ${isSelected ? "selected" : ""}>${escapeHtml(col.name)} (${escapeHtml(typeStr)})</option>`;
          });

          targetColHtml = `
            <select class="mapping-select ${isCustomMapped ? "custom-mapped" : ""}" data-source-col="${escapeHtml(sourceName)}" title="Map source column '${escapeHtml(sourceName)}' to a target column">
              ${optionsHtml}
            </select>
          `;
        } else {
          targetColHtml = `<strong>${escapeHtml(targetName || "-")}</strong>`;
        }

        tr.innerHTML = `
          <td><strong>${escapeHtml(sourceName)}</strong></td>
          <td>${sourceType}</td>
          <td><span class="badge ${badgeClass}">${escapeHtml(diff.status || "UNKNOWN")}</span></td>
          <td>${targetColHtml}</td>
          <td>${targetType}</td>
          <td><small class="text-muted">${risk}${message}</small></td>
        `;

        tbody.appendChild(tr);
      });

      // Attach change listeners to mapping dropdowns
      const selects = tbody.querySelectorAll(".mapping-select");
      selects.forEach(function (sel) {
        sel.addEventListener("change", function (e) {
          const srcCol = e.target.getAttribute("data-source-col");
          const selectedTgt = e.target.value.trim();
          if (selectedTgt) {
            currentMapping[srcCol] = selectedTgt;
          } else {
            delete currentMapping[srcCol];
          }
          if (typeof currentOnMappingChange === "function") {
            currentOnMappingChange({ ...currentMapping });
          }
        });
      });
    }
  };

  function escapeHtml(str) {
    if (str === null || str === undefined) return "";
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#039;");
  }

  window.SchemaDiffViewer = SchemaDiffViewer;
})(window);
