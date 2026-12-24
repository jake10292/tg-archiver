/* Reading tracker. Only the navigation hook and dashboard utilities are shared. */
const readingTracker = (() => {
  const byId = id => document.getElementById("rt" + id);
  const labels = { reading: "Reading", waiting: "Waiting to read", read: "Read", on_hold: "On hold", dropped: "Dropped" };
  const list = byId("List"), search = byId("Search"), sort = byId("Sort"), behind = byId("Behind");
  const editor = byId("Editor"), form = byId("Form"), importer = byId("Importer");
  const esc = escapeHtml;
  let status = "", page = 1, entries = [], editing = null, request, previewRequest, pending;
  let committing = false, catalog = {}, covers = {}, coversPending = false;
  const daily = byId("Daily"), publication = byId("Publication");
  const available = item => Math.max(item.latest || 0, catalog[item.id]?.reported_chapter || 0);

  async function api(path, options = {}) {
    const response = await fetch("/api/reading" + path, {cache: "no-store", ...options});
    if (response.status === 401) throw new Error("Sign in again to access your list.");
    if (!response.ok) {
      const detail = (await response.json().catch(() => ({}))).detail;
      throw new Error(Array.isArray(detail) ? detail[0].msg : detail || "Request failed (" + response.status + ").");
    }
    return response.json();
  }

  function options(status) {
    return Object.entries(labels).map(([key, label]) =>
      `<option value="${key}" ${key === status ? "selected" : ""}>${label}</option>`
    ).join("");
  }

  function cover(url) {
    // Keep the illustration behind the image until it loads, including on CDN errors.
    return `<span class="rt-cover" aria-hidden="true">
      <svg viewBox="0 0 72 100" fill="currentColor">
        <circle cx="46" cy="31" r="15" opacity=".85"/>
        <path d="M0 61 19 37 39 57 59 42 72 55V100H0Z" opacity=".36"/>
        <path d="M0 74 27 49 54 69 72 55V100H0Z" opacity=".6"/>
        <path d="M0 73 17 65 28 73 47 64 72 79V100H0Z" fill="var(--surface)"/>
        <path d="M26 74q22-8 20 0t-12 9q-10 5 12 17H26q-7-12 9-18t-9-8Z" opacity=".65"/>
        <path d="M11 20h6m-3-3v6m12-12v4m-2-2h4m32 5h4m-2-2v4" stroke="currentColor" stroke-linecap="round"/>
      </svg>
      ${url ? `<img loading="lazy" decoding="async" referrerpolicy="no-referrer" src="${esc(url)}" alt="">` : ""}
    </span>`;
  }
  document.getElementById("view-reading").addEventListener("error", event => {
    if (event.target.matches?.(".rt-cover img")) event.target.remove();
  }, true);

  function row(item, index) {
    const info = catalog[item.id];
    const latest = available(item);
    const {title, chapter, rating, last_read, author, url, tags, notes, status} = item;
    const pct = latest ? Math.min(100, chapter / latest * 100) : 0;
    const meta = [author, tags].filter(Boolean).join("  ·  ");
    return `<article class="rt-row" data-index="${index}" data-status="${status}">
      <div class="rt-main">
        <button class="rt-art" data-series aria-label="Cover and series details for ${esc(title)}">${cover(covers[item.id])}</button>
        <div class="rt-info">
          <button class="rt-title" data-edit>${esc(title)}</button>
          ${meta ? `<div class="rt-meta" title="${esc(meta)}">${esc(meta)}</div>` : ""}
          <div class="rt-meta rt-details">
            ${rating !== null ? `<strong>★ ${rating}/10</strong>` : ""}
            ${last_read ? `<span>Last read ${esc(last_read)}</span>` : ""}
            ${notes ? `<button data-edit title="${esc(notes)}">Notes</button>` : ""}
            ${url ? `<a href="${esc(url)}" target="_blank" rel="noopener noreferrer">Open ↗</a>` : ""}
          </div>
          <button class="rt-series-btn" data-series>
            ${info?.publication ? "<span>Series</span>" : ""}<b>${esc(seriesLabel(info))}</b>
            ${info?.reported_chapter ? `<span>MU ch. ${info.reported_chapter}</span>` : ""}
            ${info?.issue && info.publication ? "<span>· " + esc(info.issue) + "</span>" : ""}
            ${latest > chapter ? `<em>${Number((latest - chapter).toFixed(5))} left</em>` : ""}
          </button>
        </div>
      </div>
      <select aria-label="Status of ${esc(title)}">${options(status)}</select>
      <div class="rt-progress">
        <span>Ch. <b>${chapter}</b>${latest ? " / " + latest : ""}</span>
        ${latest ? `<div><i style="width:${pct}%"></i></div>` : ""}
      </div>
      <button class="btn rt-plus" aria-label="Add one chapter to ${esc(title)}" ${item.latest && chapter >= latest ? 'disabled title="Update the latest chapter to continue"' : ""}>+1</button>
      <button class="btn" data-edit>Edit</button>
    </article>`;
  }

  async function refresh() {
    request?.abort();
    const controller = request = new AbortController();
    const params = new URLSearchParams({q: search.value, page, sort: sort.value, behind: behind.checked});
    if (publication.value) params.set("publication", publication.value);
    if (status) params.set("status", status);
    try {
      const data = await api("?" + params, {signal: controller.signal});
      if (controller.signal.aborted) return;
      entries = data.items;
      catalog = data.series;
      covers = data.covers || {};
      coversPending = data.covers_pending;
      byId("CoverStatus").textContent = coversPending ? "Finding covers…" : "";
      daily.checked = data.daily;
      byId("AiProvider").textContent = data.ai_provider;
      page = data.page;
      const all = Object.values(data.counts).reduce((a, b) => a + b, 0);
      byId("Shelves").innerHTML = Object.entries({"": "All", ...labels}).map(([key, label]) =>
        `<button data-status="${key}" aria-pressed="${key === status}">${label} <b>${key ? data.counts[key] || 0 : all}</b></button>`
      ).join("");
      byId("Summary").textContent = `${data.total} ${data.total === 1 ? "title" : "titles"}${status ? " · " + labels[status] : ""}`;
      const filtered = status || search.value || behind.checked || publication.value;
      list.innerHTML = entries.length ? entries.map(row).join("") :
        `<div class="rt-empty"><h3>${filtered ? "No matching titles" : "Start your reading list"}</h3>
         <p>${filtered ? "Try another search or reset your filters." : "Add your first title or import a Tachimanga backup, Comick export or text list."}</p></div>`;
      const pages = Math.ceil(data.total / data.size);
      byId("Pager").hidden = pages < 2;
      byId("Page").textContent = `Page ${page} of ${pages}`;
      byId("Prev").disabled = page === 1;
      byId("Next").disabled = page >= pages;
    } catch (error) {
      if (!controller.signal.aborted) {
        byId("Summary").textContent = "Could not load titles";
        list.textContent = error.message;
        byId("Pager").hidden = true;
      }
    }
  }

  const firstPage = () => { page = 1; refresh(); };
  function reset() {
    status = search.value = publication.value = "";
    sort.value = "recent";
    behind.checked = false;
    firstPage();
  }
  byId("Shelves").onclick = event => {
    const button = event.target.closest("button");
    if (button) { status = button.dataset.status; firstPage(); }
  };
  const runSearch = debounce(firstPage, 180);
  search.oninput = () => { request?.abort(); runSearch(); };
  publication.onchange = sort.onchange = behind.onchange = firstPage;
  byId("Reset").onclick = reset;
  for (const [name, step] of [["Next", 1], ["Prev", -1]]) {
    byId(name).onclick = () => {
      page += step;
      refresh();
      byId("Search").scrollIntoView({block: "center"});
    };
  }

  function edit(item) {
    editing = item;
    form.reset();
    byId("Heading").textContent = item ? "Edit title" : "Add title";
    byId("Delete").hidden = !item;
    form.elements.status.innerHTML = options(item?.status || "waiting");
    for (const input of form.querySelectorAll("[name]")) {
      if (item) input.value = item[input.name] ?? "";
    }
    editor.querySelector(".rt-error").textContent = "";
    editor.showModal();
    form.querySelector(".rt-fields").scrollTop = 0;
  }
  byId("Add").onclick = () => edit(null);
  form.elements.chapter.onchange = () => {
    if (Number(form.elements.chapter.value) > (editing?.chapter || 0)) {
      if (form.elements.status.value === "waiting") form.elements.status.value = "reading";
      if (form.elements.last_read.value === (editing?.last_read || "")) form.elements.last_read.value = today();
    }
  };
  const path = item => item ? `/${item.id}?revision=${item.revision}` : "";
  const jsonRequest = (method, data) => ({method, headers: {"Content-Type": "application/json"}, body: JSON.stringify(data)});
  const today = () => {
    const now = new Date();
    return new Date(now - now.getTimezoneOffset() * 60000).toISOString().slice(0, 10);
  };
  async function saveForm(remove) {
    const item = editing;
    const values = Object.fromEntries(new FormData(form));
    for (const key of ["rating", "latest", "last_read"]) values[key] ||= null;
    byId("Save").disabled = byId("Delete").disabled = true;
    try {
      await api(path(item), remove ? {method: "DELETE"} : jsonRequest(item ? "PUT" : "POST", values));
      editor.close();
      showToast(remove ? "Title removed." : "Title saved.", "success");
      if (item) refresh(); else reset();
    } catch (error) {
      editor.querySelector(".rt-error").textContent = error.message;
    } finally {
      byId("Save").disabled = byId("Delete").disabled = false;
    }
  }
  form.onsubmit = event => { event.preventDefault(); saveForm(false); };
  byId("Delete").onclick = () => {
    if (confirm("Remove “" + editing.title + "” and its reading progress?")) saveForm(true);
  };

  async function quickUpdate(article, changes) {
    const {id, revision, title_key, updated_at, ...values} = entries[article.dataset.index];
    article.inert = true;
    try {
      await api(path({id, revision}), jsonRequest("PUT", {...values, ...changes}));
    } catch (error) {
      showToast(error.message, "error");
    } finally {
      refresh();
    }
  }
  list.onchange = event => {
    if (event.target.matches("select")) quickUpdate(event.target.closest("article"), {status: event.target.value});
  };
  list.onclick = event => {
    const article = event.target.closest("article");
    if (!article) return;
    const item = entries[article.dataset.index];
    if (event.target.closest("[data-series]")) showSeries(item);
    if (event.target.closest("[data-edit]")) edit(item);
    if (event.target.closest(".rt-plus")) {
      const limit = available(item);
      const chapter = Math.min(limit > item.chapter ? limit : Infinity, Number((item.chapter + 1).toFixed(8)));
      const latest = item.latest && chapter > item.latest ? null : item.latest;
      quickUpdate(article, {chapter, latest, last_read: today(), status: "reading"});
    }
  };

  const seriesDialog = byId("Series"), choices = byId("Choices"), lookup = byId("Lookup");
  const seriesError = seriesDialog.querySelector(".rt-error");
  let selectedBook, lookupRequest;
  const detailsLink = record => record.url
    ? `<a target="_blank" rel="noreferrer" href="${esc(record.url)}">${esc(record.name)} ↗</a>` : esc(record.name);

  function seriesLabel(info) {
    if (!info) return daily.checked ? "Awaiting check" : "Check series";
    if (info.mode === "off") return "Checks off";
    return info.publication || info.issue || "Choose a match";
  }

  function showSeries(item) {
    selectedBook = item;
    const info = catalog[item.id];
    byId("BookName").textContent = item.title;
    byId("CoverPreview").innerHTML = cover(covers[item.id]);
    byId("Query").value = item.title;
    byId("Match").innerHTML = [
      info?.name ? detailsLink(info) + (info.mode === "pinned" ? " · Pinned" : "") : "",
      info?.publication ? `${esc(info.publication)} · Latest chapter ${info.reported_chapter ?? "unknown"}` : "",
      esc(info?.raw_status), esc(info?.issue),
      info?.mode === "off" ? "Checks stopped for this title. Check now to resume." : "",
      info?.checked_at ? "Last checked " + new Date(info.checked_at * 1000).toLocaleString() : ""
    ].filter(Boolean).join("<br>");
    byId("Refresh").textContent = info?.series_id ? "Refresh" : "Check now";
    byId("Unlink").hidden = info?.mode === "off";
    choices.textContent = seriesError.textContent = "";
    seriesDialog.showModal();
  }

  seriesDialog.onclose = () => lookupRequest?.abort();
  lookup.onsubmit = async event => {
    event.preventDefault();
    lookupRequest?.abort();
    const controller = lookupRequest = new AbortController();
    seriesError.textContent = "";
    choices.textContent = "Searching MangaUpdates…";
    try {
      const result = await api("/series/search", {
        ...jsonRequest("POST", {query: byId("Query").value.trim()}), signal: controller.signal
      });
      if (controller.signal.aborted) return;
      choices.innerHTML = result.items.map(record =>
        `<div>${cover(record.cover_url)}<span>${detailsLink(record)}<small>${esc([record.kind, record.year].filter(Boolean).join(" · "))}</small></span>
        <button class="btn" data-pin="${record.series_id}">Use match</button></div>`
      ).join("") || "No results. Try another spelling.";
    } catch (error) {
      if (controller.signal.aborted) return;
      choices.textContent = "";
      seriesError.textContent = error.message;
    }
  };

  async function changeSeries(action, series_id) {
    lookupRequest?.abort();
    seriesError.textContent = "";
    seriesDialog.querySelector(".rt-import-body").inert = true;
    const book = selectedBook;
    try {
      await api("/series/" + book.id, jsonRequest("POST", {action, series_id}));
      await refresh();
      if (selectedBook !== book || !seriesDialog.open) return;
      if (action === "refresh" && catalog[book.id]?.issue) {
        showSeries(book);
        lookup.requestSubmit();
      } else {
        seriesDialog.close();
        showToast(action === "off" ? "Series unlinked." : "Series updated.", "success");
      }
    } catch (error) {
      if (selectedBook === book) seriesError.textContent = error.message;
    } finally {
      seriesDialog.querySelector(".rt-import-body").inert = false;
    }
  }
  byId("Refresh").onclick = () => changeSeries("refresh");
  byId("Unlink").onclick = () => changeSeries("off");
  choices.onclick = event => {
    const button = event.target.closest("[data-pin]");
    if (button) changeSeries("pin", Number(button.dataset.pin));
  };
  daily.onchange = async () => {
    daily.disabled = true;
    try {
      await api("/series/daily?enabled=" + daily.checked, {method: "PUT"});
      showToast(daily.checked ? "Daily checks enabled. Reading titles are checked first." : "Daily checks stopped.", "success");
      await refresh();
    } catch (error) {
      daily.checked = !daily.checked;
      showToast(error.message, "error");
    } finally {
      daily.disabled = false;
    }
  };
  let lastPoll = 0;
  setInterval(() => {
    if ((coversPending || (daily.checked && Date.now() - lastPoll >= 30000)) && !daily.disabled && !document.hidden &&
        document.getElementById("view-reading").classList.contains("active") &&
        !document.querySelector("dialog[open]") && !list.contains(document.activeElement) &&
        !list.querySelector("[inert]")) {
      lastPoll = Date.now();
      refresh();
    }
  }, 8000);

  for (const dialog of [editor, importer, seriesDialog]) {
    dialog.onkeydown = event => event.stopPropagation();
    dialog.oncancel = event => { if (committing || byId("Save").disabled) event.preventDefault(); };
    for (const button of dialog.querySelectorAll("[data-close]")) {
      button.onclick = () => { if (!committing && !byId("Save").disabled) dialog.close(); };
    }
  }

  const file = byId("File"), report = byId("Report"), review = byId("Review");
  const confirmImport = byId("Confirm"), merge = byId("Merge");
  const importError = importer.querySelector(".rt-error");
  let shown = 0, existing;
  function showMore() {
    const items = pending.slice(shown, shown + 50);
    byId("Sample").insertAdjacentHTML("beforeend", items.map((item, idx) =>
      `<div><b>${esc(item.title)}${existing.has(shown + idx) ? " · Existing" : ""}</b><span>${labels[item.status]} · Ch. ${item.chapter}</span></div>`
    ).join(""));
    shown += items.length;
    byId("More").hidden = shown >= pending.length;
    byId("More").textContent = `Show more titles (${shown} of ${pending.length})`;
  }
  byId("More").onclick = showMore;
  function clearPreview() {
    previewRequest?.abort();
    pending = null;
    review.hidden = true;
    merge.checked = false;
    confirmImport.disabled = true;
    report.textContent = importError.textContent = byId("Sample").textContent = "";
  }
  importer.onclose = () => { byId("AiHelp").hidden = true; file.value = ""; clearPreview(); };
  byId("Import").onclick = () => importer.showModal();
  file.onchange = () => prepare(false);
  byId("AiPreview").onclick = () => prepare(true);
  async function prepare(useAI) {
    clearPreview();
    const selected = file.files[0];
    const kind = useAI ? "ai" : selected?.name.split(".").pop().toLowerCase();
    byId("AiHelp").hidden = true;
    if (!selected) return;
    if (!useAI && !["tmb","txt","csv","tsv","json"].includes(kind)) {
      byId("AiHelp").hidden = false;
      report.textContent = "This format needs an AI preview.";
      return;
    }
    const controller = previewRequest = new AbortController();
    report.textContent = useAI ? "Converting with AI…" : "Preparing preview…";
    const headers = {"Content-Type": "application/octet-stream"};
    if (useAI) headers["X-Reading-AI"] = "preview";
    try {
      const data = await api("/preview?format=" + kind, {
        method: "POST", body: selected, headers, signal: controller.signal
      });
      if (controller.signal.aborted) return;
      pending = data.items;
      byId("AiHelp").hidden = useAI || kind === "tmb" || (!data.skipped && kind !== "txt" && kind !== "json");
      report.textContent = [
        useAI ? "AI preview · Verify titles, chapters and statuses before importing." : "",        `${pending.length - data.existing} new · ${data.existing} already on your list · ${data.duplicates} repeats combined · ${data.skipped} skipped`,
        data.invalid_dates ? `${data.invalid_dates} invalid dates left blank.` : "", ...data.errors
      ].filter(Boolean).join("\n");
      shown = 0;
      existing = new Set(data.matches);
      showMore();
      review.hidden = false;
      confirmImport.disabled = false;
    } catch (error) {
      if (!controller.signal.aborted) {
        byId("AiHelp").hidden = kind === "tmb";
        report.textContent = "";
        importError.textContent = error.message;
      }
    }
  };
  confirmImport.onclick = async () => {
    committing = file.disabled = merge.disabled = confirmImport.disabled = true;
    try {
      const result = await api("/import?merge=" + merge.checked, jsonRequest("POST", pending));
      importer.close();
      reset();
      showToast(`${result.added} added · ${result.updated} updated · ${result.unchanged} unchanged`, "success");
    } catch (error) {
      importError.textContent = error.message;
    } finally {
      committing = file.disabled = merge.disabled = confirmImport.disabled = false;
    }
  };
  return {refresh};
})();
