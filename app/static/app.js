"use strict";

function _safeReadStorage(key, fallback = "") {
  try {
    const val = localStorage.getItem(key);
    return val === null ? fallback : val;
  } catch {
    return fallback;
  }
}

function _safeWriteStorage(key, value) {
  try {
    localStorage.setItem(key, value);
  } catch {}
}

const _savedLayout = _safeReadStorage("tg_archiver_ui_layout", "studio");
const _savedDensity = _safeReadStorage("tg_archiver_grid_density", "comfortable");

const state = {
  activeTab: "archive",
  uiLayout: _savedLayout === "classic" ? "classic" : "studio",
  sidebarCollapsed: _safeReadStorage("tg_archiver_sidebar_collapsed", "0") === "1",
  gridDensity: ["compact", "comfortable", "large"].includes(_savedDensity) ? _savedDensity : "comfortable",
  providers: [],
  tgChannels: [],
  tgDialogs: [],
  tgDc: {},
  tgDialogsRefreshedAt: null,
  tgSelectedChannelId: null,
  tgDialogSearch: "",
  jobs: [],
  jobStatusFilter: "all",
  jobLaneFilter: "",
  jobLogOpen: new Map(),
  hostedItems: [],
  latestUploadedLink: "",
  ws: null,
  wsLastMsgAt: Date.now(),
  wsConnectStartedAt: 0,
  wsReconnectAttempts: 0,
  wsReconnectTimer: null,
  _lastWakeResyncAt: 0,
  telemetry: {
    latest: { rx_mb_s: 0, tx_mb_s: 0, iface: "", timestamp: 0 },
    history: [],
    iface: "",
    mode: "",
  },
  expandedJobFiles: new Set(),
  jobActivityCache: new Map(),
  jobActivityPending: new Set(),
  jobActivityFetchedAt: new Map(),
  _heartbeatAnchors: new Map(),
  bootId: null,
  restartingServer: false,
  _navSignature: "",

  // File Drop & Upload state
  dropFiles: [],
  dropIsFolder: false,
  dropMode: "host",
  uploadAbort: null,
  activeUploadId: null,

  // Archive search & curation state
  q: "",
  creator: "",
  tag: "",
  source_site: "",
  source_channel_id: "",
  batch_num: "",
  date_from: "",
  date_to: "",
  favorites_only: false,
  sortBeforeFavorites: "recently_added",
  uncategorized_only: false,
  grouped: false,
  media_type: "",
  sort: "recently_added",
  seed: "",
  limit: 24,
  offset: 0,
  total: 0,
  zipPassword: null,
  facetsData: null,
  currentItems: [],
  bulkSelectMode: false,
  selectedCards: new Map(),
  expandedVolumeKeys: new Set(),
  expandedCaptionKeys: new Set(),
  expandedBatchKeys: new Set(),
  cardSlideIndices: new Map(),
  editingGroupKey: "",
  editingOldCreator: "",
  directoryKind: "creators",
  aliasesData: [],
  aiOrg: {
    runId: null,
    pollTimer: null,
    status: "idle",
    suggestions: [],
    approvedKeys: new Set(),
    editedByKey: new Map(),
    recentBatches: [],
    lastEstimate: null,
    selectedKeys: [],
  },
  channelRules: {
    channelId: null,
    title: "",
    samples: [],
    sampleSource: "auto",
    previewTimer: null,
  },
  lightbox: {
    slides: [],
    index: 0,
    title: "",
    item: null,
    zoom: 1,
    panX: 0,
    panY: 0,
  },
};

const els = {
  appSidebar: document.getElementById("appSidebar"),
  sidebarCollapseBtn: document.getElementById("sidebarCollapseBtn"),
  sidebarCloseBtn: document.getElementById("sidebarCloseBtn"),
  sidebarBackdrop: document.getElementById("sidebarBackdrop"),
  mobileSidebarBtn: document.getElementById("mobileSidebarBtn"),
  mobileHeaderMoreBtn: document.getElementById("mobileHeaderMoreBtn"),
  activeViewTitle: document.getElementById("activeViewTitle"),
  layoutModeSeg: document.getElementById("layoutModeSeg"),
  diskArea: document.getElementById("diskArea"),
  diskPillBtn: document.getElementById("diskPillBtn"),
  diskDot: document.getElementById("diskDot"),
  diskPillText: document.getElementById("diskPillText"),

  diskText: document.getElementById("diskText"),
  diskBar: document.getElementById("diskBar"),
  diskGuardNote: document.getElementById("diskGuardNote"),
  statGrouped: document.getElementById("statGrouped"),
  statParts: document.getElementById("statParts"),
  statBatches: document.getElementById("statBatches"),
  statLinked: document.getElementById("statLinked"),
  statTgStored: document.getElementById("statTgStored"),
  statCheckpoint: document.getElementById("statCheckpoint"),
  wsStatusPill: document.getElementById("wsStatusPill"),
  navTabsBar: document.getElementById("navTabsBar"),
  viewArchive: document.getElementById("view-archive"),
  viewJobs: document.getElementById("view-jobs"),
  viewDrop: document.getElementById("view-drop"),
  viewAi: document.getElementById("view-ai"),
  viewProvider: document.getElementById("view-provider"),
  providerViewContainer: document.getElementById("providerViewContainer"),
  jobsListContainer: document.getElementById("jobsListContainer"),
  liveTrafficCard: document.getElementById("liveTrafficCard"),
  trafficStatusBadge: document.getElementById("trafficStatusBadge"),
  trafficStatusText: document.getElementById("trafficStatusText"),
  trafficMetaLabel: document.getElementById("trafficMetaLabel"),
  trafficRxVal: document.getElementById("trafficRxVal"),
  trafficTxVal: document.getElementById("trafficTxVal"),
  trafficSparklineSvg: document.getElementById("trafficSparklineSvg"),
  trafficScaleMax: document.getElementById("trafficScaleMax"),
  copyLatestLinkBtn: document.getElementById("copyLatestLinkBtn"),
  refreshJobsBtn: document.getElementById("refreshJobsBtn"),
  parallelExternalLaneToggle: document.getElementById("parallelExternalLaneToggle"),

  storageHealthBtn: document.getElementById("storageHealthBtn"),
  backupDbBtn: document.getElementById("backupDbBtn"),
  storageHealthModal: document.getElementById("storageHealthModal"),
  storageHealthBody: document.getElementById("storageHealthBody"),
  refreshStorageHealthBtn: document.getElementById("refreshStorageHealthBtn"),
  cleanupOrphansBtn: document.getElementById("cleanupOrphansBtn"),
  closeStorageHealthModalBtn: document.getElementById("closeStorageHealthModalBtn"),
  cancelStorageHealthBtn: document.getElementById("cancelStorageHealthBtn"),

  editSetModal: document.getElementById("editSetModal"),
  editSetForm: document.getElementById("editSetForm"),
  editSetGroupSubtitle: document.getElementById("editSetGroupSubtitle"),
  editSetCreator: document.getElementById("editSetCreator"),
  editSetSaveAliasWrap: document.getElementById("editSetSaveAliasWrap"),
  editSetSaveAliasChk: document.getElementById("editSetSaveAliasChk"),
  editSetSaveAliasLabel: document.getElementById("editSetSaveAliasLabel"),
  editSetCaption: document.getElementById("editSetCaption"),
  editSetTags: document.getElementById("editSetTags"),
  closeEditSetModalBtn: document.getElementById("closeEditSetModalBtn"),
  cancelEditSetModalBtn: document.getElementById("cancelEditSetModalBtn"),

  bulkActionBar: document.getElementById("bulkActionBar"),
  bulkSelectedCount: document.getElementById("bulkSelectedCount"),
  bulkStorage: document.getElementById("bulkStorage"),
  bulkTotals: document.getElementById("bulkTotals"),
  bulkSelectAllBtn: document.getElementById("bulkSelectAllBtn"),
  bulkSelectPageBtn: document.getElementById("bulkSelectPageBtn"),
  bulkClearSelectionBtn: document.getElementById("bulkClearSelectionBtn"),
  bulkFavBtn: document.getElementById("bulkFavBtn"),
  bulkUnfavBtn: document.getElementById("bulkUnfavBtn"),
  bulkEditBtn: document.getElementById("bulkEditBtn"),
  bulkAiCleanBtn: document.getElementById("bulkAiCleanBtn"),
  bulkCopyLinksBtn: document.getElementById("bulkCopyLinksBtn"),
  bulkDoneBtn: document.getElementById("bulkDoneBtn"),
  bulkEditModal: document.getElementById("bulkEditModal"),
  bulkEditForm: document.getElementById("bulkEditForm"),
  bulkEditSubtitle: document.getElementById("bulkEditSubtitle"),
  bulkEditCreator: document.getElementById("bulkEditCreator"),
  bulkEditAddTags: document.getElementById("bulkEditAddTags"),
  bulkEditReplaceTags: document.getElementById("bulkEditReplaceTags"),
  closeBulkEditModalBtn: document.getElementById("closeBulkEditModalBtn"),
  cancelBulkEditModalBtn: document.getElementById("cancelBulkEditModalBtn"),

  directoryModal: document.getElementById("directoryModal"),
  directorySearchInput: document.getElementById("directorySearchInput"),
  directoryKindSeg: document.getElementById("directoryKindSeg"),
  directoryAliasPanel: document.getElementById("directoryAliasPanel"),
  aliasCreateForm: document.getElementById("aliasCreateForm"),
  aliasInput: document.getElementById("aliasInput"),
  aliasCanonicalInput: document.getElementById("aliasCanonicalInput"),
  aliasCountSummary: document.getElementById("aliasCountSummary"),
  applyAliasesBtn: document.getElementById("applyAliasesBtn"),
  canonicalCreatorsDatalist: document.getElementById("canonicalCreatorsDatalist"),
  directoryListContainer: document.getElementById("directoryListContainer"),
  closeDirectoryModalBtn: document.getElementById("closeDirectoryModalBtn"),
  openAliasManagerMenuBtn: document.getElementById("openAliasManagerMenuBtn"),

  aiOrganizerModal: document.getElementById("aiOrganizerModal"),
  closeAiOrganizerBtn: document.getElementById("closeAiOrganizerBtn"),
  cancelAiOrganizerBtn: document.getElementById("cancelAiOrganizerBtn"),
  aiOrgScopeSelect: document.getElementById("aiOrgScopeSelect"),
  aiOrgLimitSelect: document.getElementById("aiOrgLimitSelect"),
  aiOrgBatchSizeSelect: document.getElementById("aiOrgBatchSizeSelect"),
  aiOrgEstimateBox: document.getElementById("aiOrgEstimateBox"),
  aiOrgStartBtn: document.getElementById("aiOrgStartBtn"),
  aiOrgPauseBtn: document.getElementById("aiOrgPauseBtn"),
  aiOrgResumeBtn: document.getElementById("aiOrgResumeBtn"),
  aiOrgStopBtn: document.getElementById("aiOrgStopBtn"),
  aiOrgUndoLastBtn: document.getElementById("aiOrgUndoLastBtn"),
  aiOrgProgressWrap: document.getElementById("aiOrgProgressWrap"),
  aiOrgProgressText: document.getElementById("aiOrgProgressText"),
  aiOrgUsageLive: document.getElementById("aiOrgUsageLive"),
  aiOrgProgressBar: document.getElementById("aiOrgProgressBar"),
  aiOrgReviewToolbar: document.getElementById("aiOrgReviewToolbar"),
  aiOrgSelectHighBtn: document.getElementById("aiOrgSelectHighBtn"),
  aiOrgSelectSuggestedBtn: document.getElementById("aiOrgSelectSuggestedBtn"),
  aiOrgSelectAllBtn: document.getElementById("aiOrgSelectAllBtn"),
  aiOrgSelectNoneBtn: document.getElementById("aiOrgSelectNoneBtn"),
  aiOrgShowUnchangedChk: document.getElementById("aiOrgShowUnchangedChk"),
  aiOrgActualUsageBadge: document.getElementById("aiOrgActualUsageBadge"),
  aiOrgReviewList: document.getElementById("aiOrgReviewList"),
  aiOrgSelectedSummary: document.getElementById("aiOrgSelectedSummary"),
  aiOrgCommitBtn: document.getElementById("aiOrgCommitBtn"),

  channelRulesModal: document.getElementById("channelRulesModal"),
  closeChannelRulesBtn: document.getElementById("closeChannelRulesBtn"),
  cancelChannelRulesBtn: document.getElementById("cancelChannelRulesBtn"),
  channelRulesSubtitle: document.getElementById("channelRulesSubtitle"),
  crEnabledChk: document.getElementById("crEnabledChk"),
  crSampleSourceSelect: document.getElementById("crSampleSourceSelect"),
  crLoadSamplesBtn: document.getElementById("crLoadSamplesBtn"),
  crAiProposeBtn: document.getElementById("crAiProposeBtn"),
  crTestLiveBtn: document.getElementById("crTestLiveBtn"),
  crStatusBanner: document.getElementById("crStatusBanner"),
  crReplyBehaviorSelect: document.getElementById("crReplyBehaviorSelect"),
  crHashtagStrategySelect: document.getElementById("crHashtagStrategySelect"),
  crCreatorRegexes: document.getElementById("crCreatorRegexes"),
  crCharacterRegexes: document.getElementById("crCharacterRegexes"),
  crPromoKeywords: document.getElementById("crPromoKeywords"),
  crStripRegexes: document.getElementById("crStripRegexes"),
  crGenericTags: document.getElementById("crGenericTags"),
  crPromoRegexes: document.getElementById("crPromoRegexes"),
  crPreviewSummary: document.getElementById("crPreviewSummary"),
  crPreviewList: document.getElementById("crPreviewList"),
  crDeleteRulesBtn: document.getElementById("crDeleteRulesBtn"),
  saveChannelRulesBtn: document.getElementById("saveChannelRulesBtn"),

  openMirrorModalBtn: document.getElementById("openMirrorModalBtn"),
  mirrorCoverageMenuMeta: document.getElementById("mirrorCoverageMenuMeta"),
  mirrorBackfillMenuBtn: document.getElementById("mirrorBackfillMenuBtn"),
  mirrorSettingsModal: document.getElementById("mirrorSettingsModal"),
  closeMirrorModalBtn: document.getElementById("closeMirrorModalBtn"),
  cancelMirrorModalBtn: document.getElementById("cancelMirrorModalBtn"),
  mirrorSettingsForm: document.getElementById("mirrorSettingsForm"),
  mirrorEnabledToggle: document.getElementById("mirrorEnabledToggle"),
  mirrorChannelIdInput: document.getElementById("mirrorChannelIdInput"),
  mirrorCoverageReadout: document.getElementById("mirrorCoverageReadout"),
  mirrorTestResultBox: document.getElementById("mirrorTestResultBox"),
  saveTestMirrorBtn: document.getElementById("saveTestMirrorBtn"),
  mirrorBackfillModalBtn: document.getElementById("mirrorBackfillModalBtn"),

  openAiSettingsBtn: document.getElementById("openAiSettingsBtn"),
  aiTabSettingsBtn: document.getElementById("aiTabSettingsBtn"),
  aiSettingsModal: document.getElementById("aiSettingsModal"),
  aiSettingsForm: document.getElementById("aiSettingsForm"),
  closeAiModalBtn: document.getElementById("closeAiModalBtn"),
  cancelAiModalBtn: document.getElementById("cancelAiModalBtn"),
  aiProviderSelect: document.getElementById("aiProviderSelect"),
  aiModelInput: document.getElementById("aiModelInput"),
  aiApiKeyField: document.getElementById("aiApiKeyField"),
  aiApiKeyInput: document.getElementById("aiApiKeyInput"),
  aiOllamaUrlField: document.getElementById("aiOllamaUrlField"),
  aiOllamaUrlInput: document.getElementById("aiOllamaUrlInput"),
  aiVisionToggle: document.getElementById("aiVisionToggle"),
  aiTestResultBox: document.getElementById("aiTestResultBox"),
  testAiConnBtn: document.getElementById("testAiConnBtn"),
  aiAnalyzeForm: document.getElementById("aiAnalyzeForm"),
  aiUrlsInput: document.getElementById("aiUrlsInput"),
  aiPromptInput: document.getElementById("aiPromptInput"),
  aiSiteContextSelect: document.getElementById("aiSiteContextSelect"),
  aiFetchStrategy: document.getElementById("aiFetchStrategy"),
  aiCrawlMode: document.getElementById("aiCrawlMode"),
  aiMaxSteps: document.getElementById("aiMaxSteps"),
  aiForceFresh: document.getElementById("aiForceFresh"),
  aiAnalyzeBtn: document.getElementById("aiAnalyzeBtn"),
  aiPreviewContainer: document.getElementById("aiPreviewContainer"),
  recipesListContainer: document.getElementById("recipesListContainer"),
  refreshRecipesBtn: document.getElementById("refreshRecipesBtn"),

  dropZone: document.getElementById("dropZone"),
  dropFilesInput: document.getElementById("dropFilesInput"),
  dropFolderInput: document.getElementById("dropFolderInput"),
  dropSelectionInfo: document.getElementById("dropSelectionInfo"),
  dropModeSeg: document.getElementById("dropModeSeg"),
  dropHostOptions: document.getElementById("dropHostOptions"),
  dropArchiveOptions: document.getElementById("dropArchiveOptions"),
  dropVisibility: document.getElementById("dropVisibility"),
  dropExpiry: document.getElementById("dropExpiry"),
  dropBundleName: document.getElementById("dropBundleName"),
  dropCreator: document.getElementById("dropCreator"),
  dropTags: document.getElementById("dropTags"),
  dropCaption: document.getElementById("dropCaption"),
  dropProgressWrap: document.getElementById("dropProgressWrap"),
  dropProgressText: document.getElementById("dropProgressText"),
  dropProgressSpeed: document.getElementById("dropProgressSpeed"),
  dropProgressBar: document.getElementById("dropProgressBar"),
  startUploadBtn: document.getElementById("startUploadBtn"),
  cancelUploadBtn: document.getElementById("cancelUploadBtn"),
  clearUploadSelectionBtn: document.getElementById("clearUploadSelectionBtn"),
  vaultQuotaText: document.getElementById("vaultQuotaText"),
  vaultQuotaBar: document.getElementById("vaultQuotaBar"),
  vaultSearchInput: document.getElementById("vaultSearchInput"),
  vaultListContainer: document.getElementById("vaultListContainer"),
  purgeExpiredBtn: document.getElementById("purgeExpiredBtn"),
  refreshVaultBtn: document.getElementById("refreshVaultBtn"),

  customSiteModal: document.getElementById("customSiteModal"),
  customSiteForm: document.getElementById("customSiteForm"),
  closeCustomModalBtn: document.getElementById("closeCustomModalBtn"),
  cancelCustomModalBtn: document.getElementById("cancelCustomModalBtn"),
  csEngine: document.getElementById("csEngine"),
  csCssField: document.getElementById("csCssField"),

  copyPwdBtn: document.getElementById("copyPwdBtn"),
  maintenanceDropdownWrap: document.getElementById("maintenanceDropdownWrap"),
  maintenanceMenuBtn: document.getElementById("maintenanceMenuBtn"),
  maintenanceMenu: document.getElementById("maintenanceMenu"),
  backfillDryBtn: document.getElementById("backfillDryBtn"),
  backfillLiveBtn: document.getElementById("backfillLiveBtn"),
  backfillThumbsBtn: document.getElementById("backfillThumbsBtn"),
  backfillThumbsStats: document.getElementById("backfillThumbsStats"),
  normalizeCreatorsBtn: document.getElementById("normalizeCreatorsBtn"),
  exportCsvBtn: document.getElementById("exportCsvBtn"),
  restartServerBtn: document.getElementById("restartServerBtn"),
  serverRestartBanner: document.getElementById("serverRestartBanner"),
  serverRestartText: document.getElementById("serverRestartText"),
  searchInput: document.getElementById("searchInput"),
  clearSearchBtn: document.getElementById("clearSearchBtn"),
  filtersToggleBtn: document.getElementById("filtersToggleBtn"),
  archiveSortSelect: document.getElementById("archiveSortSelect"),
  reshuffleBtn: document.getElementById("reshuffleBtn"),
  archiveChannelSelect: document.getElementById("archiveChannelSelect"),
  favoritesOnlyBtn: document.getElementById("favoritesOnlyBtn"),
  favoritesCountBadge: document.getElementById("favoritesCountBadge"),
  uncategorizedOnlyBtn: document.getElementById("uncategorizedOnlyBtn"),
  uncategorizedFilterCountBadge: document.getElementById("uncategorizedFilterCountBadge"),
  groupedToggleBtn: document.getElementById("groupedToggleBtn"),
  mediaTypeSeg: document.getElementById("mediaTypeSeg"),
  tagsDirectoryBtn: document.getElementById("tagsDirectoryBtn"),
  openAiOrganizerBtn: document.getElementById("openAiOrganizerBtn"),
  uncategorizedCountBadge: document.getElementById("uncategorizedCountBadge"),
  aiTabOrganizerBtn: document.getElementById("aiTabOrganizerBtn"),
  gridDensitySeg: document.getElementById("gridDensitySeg"),
  bulkSelectToggleBtn: document.getElementById("bulkSelectToggleBtn"),
  activeFiltersPills: document.getElementById("activeFiltersPills"),
  archiveFilterDrawer: document.getElementById("archiveFilterDrawer"),
  thumbLightboxModal: document.getElementById("thumbLightboxModal"),
  lightboxTitle: document.getElementById("lightboxTitle"),
  lightboxMediaBadge: document.getElementById("lightboxMediaBadge"),
  lightboxCounter: document.getElementById("lightboxCounter"),
  lightboxOrigLink: document.getElementById("lightboxOrigLink"),
  closeLightboxBtn: document.getElementById("closeLightboxBtn"),
  lightboxPrevBtn: document.getElementById("lightboxPrevBtn"),
  lightboxNextBtn: document.getElementById("lightboxNextBtn"),
  lightboxStage: document.getElementById("lightboxStage"),
  lightboxMediaFrame: document.getElementById("lightboxMediaFrame"),
  lightboxImg: document.getElementById("lightboxImg"),
  lightboxZoomOutBtn: document.getElementById("lightboxZoomOutBtn"),
  lightboxZoomResetBtn: document.getElementById("lightboxZoomResetBtn"),
  lightboxZoomInBtn: document.getElementById("lightboxZoomInBtn"),
  lightboxFavBtn: document.getElementById("lightboxFavBtn"),
  lightboxEditBtn: document.getElementById("lightboxEditBtn"),
  lightboxScrubRow: document.getElementById("lightboxScrubRow"),
  lightboxScrub: document.getElementById("lightboxScrub"),
  lightboxFilmstrip: document.getElementById("lightboxFilmstrip"),
  jobStatusFilterSeg: document.getElementById("jobStatusFilterSeg"),
  resetFiltersBtn: document.getElementById("resetFiltersBtn"),
  filterCreator: document.getElementById("filterCreator"),
  filterTag: document.getElementById("filterTag"),
  filterSource: document.getElementById("filterSource"),
  filterBatch: document.getElementById("filterBatch"),
  filterDateFrom: document.getElementById("filterDateFrom"),
  filterDateTo: document.getElementById("filterDateTo"),
  creatorChips: document.getElementById("creatorChips"),
  tagChips: document.getElementById("tagChips"),
  resultsSummary: document.getElementById("resultsSummary"),
  resultsSummaryBottom: document.getElementById("resultsSummaryBottom"),
  paginationTop: document.getElementById("paginationTop"),
  paginationBottom: document.getElementById("paginationBottom"),
  cardsContainer: document.getElementById("cardsContainer"),
  helpPopover: document.getElementById("helpPopover"),
  toastContainer: document.getElementById("toastContainer"),
};

function showToast(message, type = "info") {
  if (!els.toastContainer) return;
  const toast = document.createElement("div");
  toast.className = `toast ${type}`;
  toast.textContent = message;
  toast.title = "Click to dismiss";
  toast.addEventListener("click", () => toast.remove(), { once: true });
  els.toastContainer.appendChild(toast);
  while (els.toastContainer.children.length > 4) {
    els.toastContainer.firstElementChild.remove();
  }
  setTimeout(() => {
    if (toast.isConnected) toast.remove();
  }, 3800);
}

async function copyText(text, successMsg) {
  if (!text) {
    showToast("Nothing to copy.", "error");
    return;
  }
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
    } else {
      const ta = document.createElement("textarea");
      ta.value = text;
      ta.style.position = "fixed";
      ta.style.opacity = "0";
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      ta.remove();
    }
    showToast(successMsg || "Copied to clipboard!", "success");
  } catch (err) {
    showToast(`Copy failed: ${err.message}`, "error");
  }
}

async function getZipPassword() {
  if (state.zipPassword !== null) return state.zipPassword;
  const resp = await fetch("/api/secrets/zip-password");
  if (!resp.ok) throw new Error("Could not fetch archive password");
  const data = await resp.json();
  state.zipPassword = data.zip_password || "";
  return state.zipPassword;
}

async function copyZipPassword() {
  try {
    await copyText(await getZipPassword(), "7z password copied to clipboard!");
  } catch (err) {
    showToast(err.message, "error");
  }
}

function formatBytes(bytes) {
  if (bytes === null || bytes === undefined) return "";
  if (bytes >= 1024 ** 4) return `${(bytes / 1024 ** 4).toFixed(2)} TB`;
  if (bytes >= 1024 ** 3) return `${(bytes / 1024 ** 3).toFixed(2)} GB`;
  if (bytes >= 1024 ** 2) return `${(bytes / 1024 ** 2).toFixed(1)} MB`;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${bytes} B`;
}

function debounce(fn, waitMs) {
  let timer = null;
  return (...args) => {
    clearTimeout(timer);
    timer = setTimeout(() => fn(...args), waitMs);
  };
}

function escapeHtml(str) {
  return String(str || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

// ---------- Contextual "?" Help Tooltip Popover Engine ----------

const helpState = {
  activeTrigger: null,
  pinned: false,
  hideTimer: null,
};

function createHelpTip(helpText, title = "") {
  const btn = document.createElement("button");
  btn.type = "button";
  btn.className = "help-tip";
  btn.textContent = "?";
  btn.setAttribute("aria-label", title ? `Help: ${title}` : "Help");
  btn.setAttribute("aria-expanded", "false");
  btn.dataset.help = helpText || "";
  if (title) btn.dataset.helpTitle = title;
  return btn;
}

function hideHelpPopover() {
  clearTimeout(helpState.hideTimer);
  if (helpState.activeTrigger) {
    helpState.activeTrigger.setAttribute("aria-expanded", "false");
  }
  helpState.activeTrigger = null;
  helpState.pinned = false;
  if (els.helpPopover) {
    els.helpPopover.hidden = true;
    els.helpPopover.innerHTML = "";
  }
}

function positionHelpPopover(trigger) {
  const pop = els.helpPopover;
  if (!pop || !trigger || !trigger.isConnected) return;
  const tRect = trigger.getBoundingClientRect();
  pop.style.left = "0px";
  pop.style.top = "0px";
  pop.hidden = false;

  const pRect = pop.getBoundingClientRect();
  const margin = 12;
  let left = tRect.left + tRect.width / 2 - pRect.width / 2;
  left = Math.max(margin, Math.min(window.innerWidth - pRect.width - margin, left));

  let top = tRect.bottom + 8;
  if (top + pRect.height + margin > window.innerHeight && tRect.top - pRect.height - 8 >= margin) {
    top = tRect.top - pRect.height - 8;
  }
  top = Math.max(margin, Math.min(window.innerHeight - pRect.height - margin, top));

  pop.style.left = `${Math.round(left)}px`;
  pop.style.top = `${Math.round(top)}px`;
}

function showHelpPopover(trigger, pin = false) {
  if (!els.helpPopover || !trigger) return;
  const text = (trigger.dataset.help || "").trim();
  if (!text) return;
  clearTimeout(helpState.hideTimer);

  if (helpState.activeTrigger && helpState.activeTrigger !== trigger) {
    helpState.activeTrigger.setAttribute("aria-expanded", "false");
  }
  helpState.activeTrigger = trigger;
  helpState.pinned = pin || helpState.pinned;
  trigger.setAttribute("aria-expanded", "true");

  const title = (trigger.dataset.helpTitle || "").trim();
  els.helpPopover.innerHTML = title
    ? `<div class="help-popover-title">${escapeHtml(title)}</div><div>${escapeHtml(text)}</div>`
    : `<div>${escapeHtml(text)}</div>`;

  positionHelpPopover(trigger);
}

function initHelpTooltips() {
  if (!els.helpPopover) return;

  document.addEventListener("click", (e) => {
    const tip = e.target.closest(".help-tip, .stat-pill-btn");
    if (tip) {
      e.preventDefault();
      e.stopPropagation();
      if (helpState.pinned && helpState.activeTrigger === tip && !els.helpPopover.hidden) {
        hideHelpPopover();
      } else {
        helpState.pinned = false;
        showHelpPopover(tip, true);
      }
      return;
    }
    if (e.target.closest("#helpPopover")) return;
    hideHelpPopover();
  });

  document.addEventListener("pointerenter", (e) => {
    if (e.pointerType === "touch") return;
    const tip = e.target.closest?.(".help-tip");
    if (tip) {
      if (!helpState.pinned || helpState.activeTrigger === tip) {
        showHelpPopover(tip, false);
      }
    }
  }, true);

  document.addEventListener("pointerleave", (e) => {
    if (e.pointerType === "touch") return;
    const tip = e.target.closest?.(".help-tip");
    if (tip && !helpState.pinned) {
      clearTimeout(helpState.hideTimer);
      helpState.hideTimer = setTimeout(() => {
        if (!helpState.pinned && !els.helpPopover.matches(":hover")) {
          hideHelpPopover();
        }
      }, 150);
    }
  }, true);

  document.addEventListener("focusin", (e) => {
    const tip = e.target.closest?.(".help-tip");
    if (tip && !helpState.pinned) {
      showHelpPopover(tip, false);
    }
  });

  document.addEventListener("focusout", (e) => {
    const tip = e.target.closest?.(".help-tip");
    if (tip && !helpState.pinned) {
      clearTimeout(helpState.hideTimer);
      helpState.hideTimer = setTimeout(() => {
        if (!helpState.pinned && document.activeElement !== els.helpPopover) {
          hideHelpPopover();
        }
      }, 120);
    }
  });

  els.helpPopover.addEventListener("pointerenter", () => clearTimeout(helpState.hideTimer));
  els.helpPopover.addEventListener("pointerleave", () => {
    if (!helpState.pinned) {
      helpState.hideTimer = setTimeout(hideHelpPopover, 140);
    }
  });

  window.addEventListener("resize", () => {
    if (!els.helpPopover.hidden && helpState.activeTrigger) {
      positionHelpPopover(helpState.activeTrigger);
    }
  });
}

// ---------- Navigation Tabs, Layout Switcher & URL Sync ----------

function getTabDisplayTitle(tabId) {
  if (tabId === "archive") return "Archive Browser";
  if (tabId === "jobs") return "Live Job Queue";
  if (tabId === "drop") return "File Drop & Host";
  if (tabId === "reading") return "Reading Tracker";
  if (tabId === "ai") return "AI Importer";
  if (tabId && tabId.startsWith("provider:")) {
    const key = tabId.slice("provider:".length);
    const match = state.providers.find((p) => p.site_key === key);
    return match ? `${match.icon || "🌐"} ${match.display_name}` : key;
  }
  return "tg_archiver";
}

function closeMobileSidebar() {
  document.body.classList.remove("sidebar-mobile-open");
  if (els.sidebarBackdrop) els.sidebarBackdrop.hidden = true;
  if (els.mobileSidebarBtn) els.mobileSidebarBtn.setAttribute("aria-expanded", "false");
}

function openMobileSidebar() {
  document.body.classList.add("sidebar-mobile-open");
  if (els.sidebarBackdrop) els.sidebarBackdrop.hidden = false;
  if (els.mobileSidebarBtn) els.mobileSidebarBtn.setAttribute("aria-expanded", "true");
}

function initThemeChooser() {
  const trigger = document.getElementById("themeBtn");
  const dialog = document.getElementById("themeDialog");
  const choices = document.getElementById("themeChoices");
  const key = "tg_archiver_ui_theme";
  const root = document.documentElement;

  for (const [id, name] of Object.entries(archiveThemes)) {
    const option = document.createElement("label");
    option.className = "theme-option";
    option.innerHTML = `
      <span class="theme-preview" data-ui-theme="${id}" aria-hidden="true">
        <i></i><i></i><i></i>
      </span>
      <span>${name}</span>
      <input type="radio" name="archive-theme" value="${id}" />`;
    choices.append(option);
  }

  function apply(value) {
    const id = validArchiveTheme(value);
    root.dataset.uiTheme = id;
    choices.querySelector(`input[value="${id}"]`).checked = true;
    trigger.title = `Color theme · ${archiveThemes[id]}`;
  }

  apply(root.dataset.uiTheme);
  choices.addEventListener("change", event => {
    apply(event.target.value);
    _safeWriteStorage(key, root.dataset.uiTheme);
  });
  window.addEventListener("storage", event => {
    if (event.key === key || event.key === null) apply(event.newValue);
  });
  trigger.addEventListener("click", () => {
    if (document.body.classList.contains("mobile-actions-open")) {
      document.body.classList.remove("mobile-actions-open");
      els.mobileHeaderMoreBtn.setAttribute("aria-expanded", "false");
      els.mobileHeaderMoreBtn.focus();
    }
    dialog.showModal();
    choices.querySelector(":checked").focus();
  });
  dialog.addEventListener("keydown", event => event.stopPropagation());
  dialog.addEventListener("click", event => {
    if (event.target !== dialog) return;
    const box = dialog.getBoundingClientRect();
    if (event.clientX < box.left || event.clientX > box.right ||
        event.clientY < box.top || event.clientY > box.bottom) dialog.close();
  });
}

function applyUiLayout(mode, { persist = true } = {}) {
  const next = mode === "classic" ? "classic" : "studio";
  sourceSearch.value = "";
  state.uiLayout = next;
  document.body.dataset.uiLayout = next;
  const themeButton = document.getElementById("themeBtn");
  if (next === "classic") els.mobileHeaderMoreBtn.before(themeButton);
  else document.getElementById("headerActionsCluster").prepend(themeButton);
  document.body.classList.remove("mobile-actions-open");
  if (els.mobileHeaderMoreBtn) els.mobileHeaderMoreBtn.setAttribute("aria-expanded", "false");
  closeMobileSidebar();
  if (els.diskArea) els.diskArea.classList.remove("is-open");
  if (els.diskPillBtn) els.diskPillBtn.setAttribute("aria-expanded", "false");
  if (persist) _safeWriteStorage("tg_archiver_ui_layout", next);
  if (els.layoutModeSeg) {
    for (const btn of els.layoutModeSeg.querySelectorAll("button[data-layout]")) {
      btn.classList.toggle("active", btn.dataset.layout === next);
    }
  }
  if (els.activeViewTitle) {
    els.activeViewTitle.textContent = getTabDisplayTitle(state.activeTab);
  }
  state._navSignature = "";
  renderNavTabs();
}

function applySidebarCollapsed(collapsed, { persist = true } = {}) {
  sourceSearch.value = "";
  filterSourceTabs();
  state.sidebarCollapsed = Boolean(collapsed);
  document.body.classList.toggle("sidebar-collapsed", state.sidebarCollapsed);
  if (els.sidebarCollapseBtn) {
    els.sidebarCollapseBtn.textContent = state.sidebarCollapsed ? "▸" : "◂";
    els.sidebarCollapseBtn.title = state.sidebarCollapsed ? "Expand sidebar" : "Collapse sidebar to icon rail";
  }
  if (persist) _safeWriteStorage("tg_archiver_sidebar_collapsed", state.sidebarCollapsed ? "1" : "0");
}

function applyGridDensity(density, { persist = true } = {}) {
  const next = ["compact", "comfortable", "large"].includes(density) ? density : "comfortable";
  state.gridDensity = next;
  if (els.cardsContainer) els.cardsContainer.dataset.density = next;
  if (els.gridDensitySeg) {
    for (const btn of els.gridDensitySeg.querySelectorAll("button[data-density]")) {
      btn.classList.toggle("active", btn.dataset.density === next);
    }
  }
  if (persist) _safeWriteStorage("tg_archiver_grid_density", next);
}

function syncUrlFromState() {
  try {
    const p = new URLSearchParams();
    if (state.activeTab && state.activeTab !== "archive") p.set("tab", state.activeTab);
    if (state.q) p.set("q", state.q);
    if (state.creator) p.set("creator", state.creator);
    if (state.tag) p.set("tag", state.tag);
    if (state.source_site) p.set("source", state.source_site);
    if (state.source_channel_id) p.set("channel", state.source_channel_id);
    if (state.favorites_only) p.set("fav", "1");
    if (state.uncategorized_only) p.set("uncat", "1");
    if (state.grouped) p.set("grouped", "1");
    if (state.media_type) p.set("media", state.media_type);
    if (state.batch_num) p.set("batch", state.batch_num);
    if (state.date_from) p.set("from", state.date_from);
    if (state.date_to) p.set("to", state.date_to);
    if (state.favorites_only || state.sort !== "recently_added") p.set("sort", state.sort);
    if ((state.sort === "random" || state.sort === "shuffle") && state.seed) p.set("seed", state.seed);
    const page = Math.floor((state.offset || 0) / (state.limit || 24)) + 1;
    if (page > 1) p.set("page", String(page));
    const qs = p.toString();
    const targetUrl = qs ? `${window.location.pathname}?${qs}` : window.location.pathname;
    if (`${window.location.pathname}${window.location.search}` !== targetUrl) {
      window.history.replaceState(null, "", targetUrl);
    }
  } catch {}
}

function restoreStateFromUrl() {
  try {
    const p = new URLSearchParams(window.location.search);
    const tab = p.get("tab");
    if (tab) state.activeTab = tab;
    state.q = (p.get("q") || "").trim();
    state.creator = (p.get("creator") || "").trim();
    state.tag = (p.get("tag") || "").trim();
    state.source_site = (p.get("source") || "").trim();
    state.source_channel_id = (p.get("channel") || "").trim();
    state.favorites_only = p.get("fav") === "1" || p.get("fav") === "true";
    state.uncategorized_only = p.get("uncat") === "1" || p.get("uncat") === "true";
    state.grouped = p.get("grouped") === "1" || p.get("grouped") === "true";
    const m = (p.get("media") || "").trim().toLowerCase();
    state.media_type = ["image", "video"].includes(m) ? m : "";
    state.batch_num = (p.get("batch") || "").trim();
    state.date_from = (p.get("from") || "").trim();
    state.date_to = (p.get("to") || "").trim();
    const sortVal = (p.get("sort") || "").trim() || (state.favorites_only ? "recently_favorited" : "recently_added");
    state.sort = sortVal === "favorited" ? "recently_favorited" : sortVal;
    state.seed = (p.get("seed") || "").trim();
    const page = Math.max(1, parseInt(p.get("page") || "1", 10) || 1);
    state.offset = (page - 1) * (state.limit || 24);

    if (els.searchInput) els.searchInput.value = state.q;
    if (els.filterCreator) els.filterCreator.value = state.creator;
    if (els.filterTag) els.filterTag.value = state.tag;
    if (els.filterBatch) els.filterBatch.value = state.batch_num;
    if (els.filterDateFrom) els.filterDateFrom.value = state.date_from;
    if (els.filterDateTo) els.filterDateTo.value = state.date_to;
    if (els.archiveSortSelect) els.archiveSortSelect.value = state.sort;
    if (els.reshuffleBtn) els.reshuffleBtn.hidden = state.sort !== "random" && state.sort !== "shuffle";
    if (els.favoritesOnlyBtn) {
      els.favoritesOnlyBtn.setAttribute("aria-pressed", String(state.favorites_only));
      els.favoritesOnlyBtn.classList.toggle("is-active", state.favorites_only);
    }
    if (els.uncategorizedOnlyBtn) {
      els.uncategorizedOnlyBtn.setAttribute("aria-pressed", String(state.uncategorized_only));
      els.uncategorizedOnlyBtn.classList.toggle("is-active", state.uncategorized_only);
    }
    if (els.groupedToggleBtn) {
      els.groupedToggleBtn.setAttribute("aria-pressed", String(state.grouped));
      els.groupedToggleBtn.classList.toggle("is-active", state.grouped);
    }
    if (els.mediaTypeSeg) {
      for (const b of els.mediaTypeSeg.querySelectorAll("button[data-media]")) {
        b.classList.toggle("active", (b.dataset.media || "") === state.media_type);
      }
    }
  } catch {}
}

const sourceSearch = document.getElementById("sourceSearch");

function filterSourceTabs() {
  const query = sourceSearch.value.toLowerCase().trim();
  const filtering = Boolean(query && sourceSearch.offsetWidth);
  for (const tab of els.navTabsBar.querySelectorAll('[data-group="sources"] [data-tab-id]')) {
    tab.hidden = filtering && !tab.textContent.toLowerCase().includes(query);
  }
}

const workspaceIcons = {
  reading: "M12 6Q7 3 2 5v14q5-2 10 1 5-3 10-1V5q-5-2-10 1v14",
  archive: "M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
  jobs: "M2 12h5l3-8 4 16 3-8h5",
  drop: "M12 16V3m-6 6 6-6 6 6M4 15v6h16v-6",
  ai: "M10 4l2 7 7 2-7 2-2 7-2-7-6-2 6-2zM18 2v6m-3-3h6",
};

function renderNavTabs() {
  const activeCount = state.jobs.filter((j) => j.status === "running" || j.status === "queued").length;
  const provSig = state.providers.map((p) => `${p.site_key}:${p.icon}:${p.display_name}`).join("|");
  const sig = `${state.uiLayout}|${state.activeTab}|${activeCount}|${state.hostedItems.length}|${provSig}`;
  if (state._navSignature === sig && els.navTabsBar.childElementCount > 0) {
    return;
  }
  state._navSignature = sig;
  els.navTabsBar.innerHTML = "";

  const makeTabBtn = (id, icon, text, badgeText = "", extraClass = "") => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.dataset.tabId = id;
    btn.className = `nav-tab ${extraClass} ${state.activeTab === id ? "active" : ""}`.trim();
    btn.title = `${icon} ${text}`.trim();

    const ic = document.createElement("span");
    ic.className = "nav-tab-icon";
    ic.setAttribute("aria-hidden", "true");
    if (id === state.activeTab) btn.setAttribute("aria-current", "page");
    if (workspaceIcons[id]) {
      ic.innerHTML = `<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round" stroke-linecap="round"><path d="${workspaceIcons[id]}"/></svg>`;
    } else {
      ic.textContent = icon;
    }
    const tx = document.createElement("span");
    tx.className = "nav-tab-text";
    tx.textContent = text;
    btn.append(ic, tx);

    if (badgeText) {
      const b = document.createElement("span");
      b.className = "tab-badge";
      b.textContent = badgeText;
      btn.appendChild(b);
    }
    btn.addEventListener("click", () => switchTab(id));
    return btn;
  };

  const wsGroup = document.createElement("div");
  wsGroup.className = "nav-group";
  wsGroup.dataset.group = "workspace";
  const wsLbl = document.createElement("div");
  wsLbl.className = "nav-group-label";
  wsLbl.textContent = "Workspace";
  wsGroup.append(
    wsLbl,
    makeTabBtn("archive", "📦", "Archive Browser"),
    makeTabBtn("jobs", "⚡", "Live Job Queue", activeCount > 0 ? String(activeCount) : ""),
    makeTabBtn("drop", "📤", "File Drop & Host", state.hostedItems.length > 0 ? String(state.hostedItems.length) : ""),
    makeTabBtn("ai", "✨", "AI Importer"),
    makeTabBtn("reading", "📖", "Reading Tracker")
  );
  els.navTabsBar.appendChild(wsGroup);

  const srcGroup = document.createElement("div");
  srcGroup.className = "nav-group";
  srcGroup.dataset.group = "sources";
  const srcLbl = document.createElement("div");
  srcLbl.className = "nav-group-label";
  srcLbl.textContent = "Sources";
  srcGroup.appendChild(srcLbl);

  if (state.providers.length) {
    const sep = document.createElement("div");
    sep.className = "nav-tab-sep";
    sep.setAttribute("role", "separator");
    sep.setAttribute("aria-orientation", "vertical");
    srcGroup.appendChild(sep);
  }

  for (const p of state.providers) {
    srcGroup.appendChild(makeTabBtn(`provider:${p.site_key}`, p.icon || "🌐", p.display_name));
  }

  const addCustomBtn = document.createElement("button");
  addCustomBtn.type = "button";
  addCustomBtn.className = "nav-tab nav-tab-add";
  addCustomBtn.title = "+ Add Custom Site";
  const addIc = document.createElement("span");
  addIc.className = "nav-tab-icon";
  addIc.setAttribute("aria-hidden", "true");
  addIc.textContent = "+";
  const addTx = document.createElement("span");
  addTx.className = "nav-tab-text";
  addTx.textContent = "Add Custom Site";
  addCustomBtn.append(addIc, addTx);
  addCustomBtn.addEventListener("click", () => {
    closeMobileSidebar();
    if (els.csCssField && els.csEngine) {
      els.csCssField.hidden = els.csEngine.value !== "css_regex";
    }
    els.customSiteModal.hidden = false;
  });
  srcGroup.appendChild(addCustomBtn);
  els.navTabsBar.appendChild(srcGroup);
  filterSourceTabs();
  if (state.uiLayout === "classic") {
    const current = els.navTabsBar.querySelector(".nav-tab.active");
    if (current) {
      const row = current.parentElement;
      row.scrollLeft = current.offsetLeft - (row.clientWidth - current.offsetWidth) / 2;
    }
  }
}

function switchTab(tabId, { syncUrl = true } = {}) {
  let targetTab = tabId || "archive";
  if (
    targetTab.startsWith("provider:") &&
    state.providers.length &&
    !state.providers.some((p) => `provider:${p.site_key}` === targetTab)
  ) {
    targetTab = "archive";
  }
  state.activeTab = targetTab;
  cancelSelectionRequest();
  updateBulkActionBar();
  els.viewArchive.classList.toggle("active", targetTab === "archive");
  els.viewJobs.classList.toggle("active", targetTab === "jobs");
  els.viewDrop.classList.toggle("active", targetTab === "drop");
  els.viewAi.classList.toggle("active", targetTab === "ai");
  document.getElementById("view-reading").classList.toggle("active", targetTab === "reading");
  els.viewProvider.classList.toggle("active", targetTab.startsWith("provider:"));
  if (els.activeViewTitle) {
    els.activeViewTitle.textContent = getTabDisplayTitle(targetTab);
  }
  closeMobileSidebar();
  renderNavTabs();
  if (syncUrl) syncUrlFromState();

  if (targetTab === "jobs") {
    renderTrafficSparkline();
    renderJobsList();
    if (!state.telemetry.history.length) {
      loadTelemetry();
    }
    if (state.expandedJobFiles.size) {
      pollExpandedJobFiles();
    }
  } else if (targetTab === "drop") {
    loadHostedMedia();
  } else if (targetTab === "reading") {
    readingTracker.refresh();
  } else if (targetTab === "ai") {
    populateAiSiteContext();
    loadDomainRecipes();
  } else if (targetTab.startsWith("provider:")) {
    const siteKey = targetTab.slice("provider:".length);
    renderProviderTab(siteKey);
  }
}

// ---------- System Status & Disk Meter ----------

function updateDiskUI(d) {
  if (!d) return;
  els.diskText.textContent = `${d.free_gb.toFixed(1)} GB free / ${d.total_gb.toFixed(0)} GB`;
  els.diskBar.style.width = `${Math.min(100, d.used_pct)}%`;
  els.diskBar.classList.remove("warn", "danger");
  if (els.diskDot) els.diskDot.classList.remove("warn", "danger");
  if (els.diskPillText) {
    els.diskPillText.innerHTML = `${d.free_gb.toFixed(1)} GB<span class="disk-pill-unit"> free</span>`;
  }

  if (!d.disk_ok) {
    els.diskBar.classList.add("danger");
    if (els.diskDot) els.diskDot.classList.add("danger");
    els.diskGuardNote.textContent = `ALERT: Below ${d.guard_min_free_gb} GB guard!`;
  } else if (d.free_gb < d.guard_min_free_gb * 1.5) {
    els.diskBar.classList.add("warn");
    if (els.diskDot) els.diskDot.classList.add("warn");
    els.diskGuardNote.textContent = `Guard: ${d.guard_min_free_gb} GB min free`;
  } else {
    els.diskGuardNote.textContent = `Healthy (${d.used_pct}% used · Guard ${d.guard_min_free_gb} GB)`;
  }
}

async function loadSystemStatus() {
  try {
    const resp = await fetch("/api/system/status");
    if (resp.status === 401) {
      window.location.href = "/login";
      return;
    }
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const data = await resp.json();
    if (data.boot_id) {
      state.bootId = data.boot_id;
    }
    updateDiskUI(data.disk);
    const s = data.stats;
    const p = data.pipeline;
    if (p && p.parallel_external_lane !== undefined && els.parallelExternalLaneToggle) {
      els.parallelExternalLaneToggle.checked = Boolean(p.parallel_external_lane);
    }
    els.statGrouped.textContent = `Grouped Sets: ${s.grouped_sets}`;
    els.statParts.textContent = `Archive Rows: ${s.archive_sets}`;
    els.statBatches.textContent = `Batches: ${s.batches}`;
    els.statLinked.textContent = `Linked Volumes: ${s.volumes_linked}/${s.volumes_total}`;
    if (els.statTgStored) {
      const totalStr = formatBytes(s.tg_stored_bytes || 0) || "0 B";
      els.statTgStored.textContent = `TG Stored: ${totalStr}`;
      const breakdownLines = [`Backup Channel Total: ${totalStr} (${s.tg_volumes_count || 0} vol)`];
      for (const ch of s.channel_storage || []) {
        if ((ch.total_bytes || 0) > 0) {
          breakdownLines.push(
            `${ch.title}: ${formatBytes(ch.total_bytes)} (${ch.batch_count} batches, ${ch.grouped_count || ch.row_count} sets)`
          );
        }
      }
      if (s.tg_volumes_missing_size > 0) {
        breakdownLines.push(`Note: ${s.tg_volumes_missing_size} volume(s) missing size_bytes`);
      }
      if ((s.local_sets_count || 0) > 0) {
        breakdownLines.push(`Local-only sets: ${s.local_sets_count}`);
      }
      const thumbCount = Number(s.thumb_count || 0);
      const thumbBytesStr = formatBytes(s.thumb_bytes || 0) || "0 B";
      const thumbSplit =
        (s.thumb_image_count || 0) > 0 || (s.thumb_video_count || 0) > 0
          ? ` (${s.thumb_image_count || 0} photos, ${s.thumb_video_count || 0} videos)`
          : "";
      breakdownLines.push(`Thumbs: ${thumbCount.toLocaleString()} (${thumbBytesStr})${thumbSplit}`);
      const mirroredVols = Number(s.mirrored_volumes ?? s.volumes_mirrored ?? 0);
      const mirrorEligible = Number(s.mirror_eligible_volumes ?? s.volumes_linked ?? 0);
      const mirrorState = s.mirror_backup_enabled
        ? `Enabled (${s.mirror_channel_title || s.mirror_backup_channel_id || "channel set"})`
        : "Disabled";
      breakdownLines.push(`Mirror Channel: ${mirroredVols}/${mirrorEligible} volumes · ${mirrorState}`);
      renderMirrorCoverage(s);
      const summaryText = breakdownLines.join("\n");
      els.statTgStored.title = summaryText;
      els.statTgStored.dataset.helpTitle = "Telegram Backup Storage";
      els.statTgStored.dataset.help = summaryText;
    }
    if (els.backfillThumbsStats) {
      const thumbCount = Number(s.thumb_count || 0);
      const thumbBytesStr = formatBytes(s.thumb_bytes || 0) || "0 B";
      els.backfillThumbsStats.textContent = `Stored: ${thumbCount.toLocaleString()} preview(s) (${thumbBytesStr})`;
    }
    els.statCheckpoint.textContent = `Last Msg ID: ${p.last_msg_id} (Next #${p.next_batch_num})`;
  } catch (err) {
    els.diskText.textContent = "Error loading status";
    console.error("Failed to load system status:", err);
  }
}

// ---------- Archive Browser (Phase 2) ----------

function syncModeBadgeCounts() {
  const data = state.facetsData;
  if (!data) return;
  if (els.favoritesCountBadge) {
    const favCnt = state.grouped
      ? Number(data.favorites_count || 0)
      : Number(data.favorites_rows_count ?? data.favorites_count ?? 0);
    els.favoritesCountBadge.textContent = String(favCnt);
  }
  if (els.uncategorizedCountBadge) {
    els.uncategorizedCountBadge.textContent = String(Number(data.uncategorized_count || 0));
  }
  if (els.uncategorizedFilterCountBadge) {
    const uncatCnt = state.grouped
      ? Number(data.uncategorized_count || 0)
      : Number(data.uncategorized_rows_count ?? data.uncategorized_count ?? 0);
    els.uncategorizedFilterCountBadge.textContent = String(uncatCnt);
  }
}

async function loadFacets() {
  try {
    const resp = await fetch("/api/facets?top_n=24");
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const data = await resp.json();
    state.facetsData = data;
    syncModeBadgeCounts();
    if (els.canonicalCreatorsDatalist) {
      els.canonicalCreatorsDatalist.innerHTML = "";
      for (const c of data.top_creators || []) {
        if (!c?.name) continue;
        const opt = document.createElement("option");
        opt.value = c.name;
        els.canonicalCreatorsDatalist.appendChild(opt);
      }
    }
    const currentSource = state.source_site;
    els.filterSource.innerHTML = '<option value="">All Sources</option>';
    for (const item of data.source_sites || []) {
      const opt = document.createElement("option");
      opt.value = item.site;
      opt.textContent = `${item.site} (${item.count})`;
      els.filterSource.appendChild(opt);
    }
    els.filterSource.value = currentSource;
    if (els.archiveChannelSelect) {
      const currentCh = state.source_channel_id;
      els.archiveChannelSelect.innerHTML = '<option value="">All Channels</option>';
      for (const ch of data.source_channels || []) {
        const opt = document.createElement("option");
        opt.value = String(ch.channel_id);
        const cnt = ch.grouped_count || ch.row_count || 0;
        const sizeNote = ch.total_bytes ? ` · ${formatBytes(ch.total_bytes)}` : "";
        opt.textContent = `${ch.title} (${cnt}${sizeNote})`;
        els.archiveChannelSelect.appendChild(opt);
      }
      els.archiveChannelSelect.value = currentCh;
    }
    renderChips(els.creatorChips, data.top_creators || [], "name", "creator");
    renderChips(els.tagChips, data.top_tags || [], "tag", "tag");
    if (els.directoryModal && !els.directoryModal.hidden) {
      renderDirectoryItems();
    }
  } catch (err) {
    console.error("Failed to load facets:", err);
  }
}

function renderChips(container, items, keyField, stateField) {
  container.innerHTML = "";
  for (const item of items) {
    const value = item[keyField];
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "chip";
    if (state[stateField] && state[stateField].toLowerCase() === value.toLowerCase()) {
      btn.classList.add("active");
    }
    btn.textContent = `${value} (${item.count})`;
    btn.addEventListener("click", () => {
      state[stateField] = state[stateField] === value ? "" : value;
      if (stateField === "creator") els.filterCreator.value = state.creator;
      if (stateField === "tag") els.filterTag.value = state.tag;
      state.offset = 0;
      loadSets();
      highlightActiveChips();
    });
    container.appendChild(btn);
  }
}

function highlightActiveChips() {
  for (const chip of els.creatorChips.querySelectorAll(".chip")) {
    const name = chip.textContent.replace(/\s*\(\d+\)$/, "");
    chip.classList.toggle("active", state.creator.toLowerCase() === name.toLowerCase());
  }
  for (const chip of els.tagChips.querySelectorAll(".chip")) {
    const tag = chip.textContent.replace(/\s*\(\d+\)$/, "");
    chip.classList.toggle("active", state.tag.toLowerCase() === tag.toLowerCase());
  }
}

function buildSearchUrl() {
  const params = new URLSearchParams();
  if (state.q) params.set("q", state.q);
  if (state.creator) params.set("creator", state.creator);
  if (state.tag) params.set("tag", state.tag);
  if (state.source_site) params.set("source_site", state.source_site);
  if (state.source_channel_id) params.set("source_channel_id", state.source_channel_id);
  if (state.batch_num) params.set("batch_num", state.batch_num);
  if (state.date_from) params.set("date_from", state.date_from);
  if (state.date_to) params.set("date_to", state.date_to);
  if (state.favorites_only) params.set("favorites_only", "true");
  if (state.uncategorized_only) params.set("uncategorized_only", "true");
  params.set("grouped", state.grouped ? "true" : "false");
  if (state.media_type) params.set("media_type", state.media_type);
  const sortVal = state.sort || "recently_added";
  params.set("sort", sortVal);
  if ((sortVal === "random" || sortVal === "shuffle") && state.seed) {
    params.set("seed", state.seed);
  }
  params.set("limit", String(state.limit));
  params.set("offset", String(state.offset));
  return `/api/sets?${params.toString()}`;
}

function updateFiltersBadge() {
  if (!els.filtersToggleBtn) return;
  const active = [
    state.creator,
    state.tag,
    state.source_site,
    state.batch_num,
    state.date_from,
    state.date_to,
  ].filter((v) => String(v || "").trim() !== "").length;
  els.filtersToggleBtn.textContent = active > 0 ? `🎛 Filters (${active})` : "🎛 Filters";
}

function setFavoritesOnly(enabled) {
  state.favorites_only = enabled;
  if (enabled) {
    state.sortBeforeFavorites = state.sort;
    state.sort = "recently_favorited";
  } else if (state.sort === "recently_favorited") {
    state.sort = state.sortBeforeFavorites;
  }
  els.archiveSortSelect.value = state.sort;
  els.favoritesOnlyBtn.setAttribute("aria-pressed", String(enabled));
  els.favoritesOnlyBtn.classList.toggle("is-active", enabled);
}

function renderActiveFiltersPills() {
  if (!els.activeFiltersPills) return;
  const pills = [];
  if (state.q) pills.push({ label: `Search: ${state.q}`, clear: () => { state.q = ""; els.searchInput.value = ""; } });
  if (state.creator) pills.push({ label: `Creator: ${state.creator}`, clear: () => { state.creator = ""; els.filterCreator.value = ""; } });
  if (state.tag) pills.push({ label: `Tag: ${state.tag}`, clear: () => { state.tag = ""; els.filterTag.value = ""; } });
  if (state.source_site) pills.push({ label: `Source: ${state.source_site}`, clear: () => { state.source_site = ""; els.filterSource.value = ""; } });
  if (state.source_channel_id) pills.push({ label: `Channel: ${state.source_channel_id}`, clear: () => { state.source_channel_id = ""; if (els.archiveChannelSelect) els.archiveChannelSelect.value = ""; } });
  if (state.favorites_only) pills.push({ label: "★ Favorites", clear: () => setFavoritesOnly(false) });
  if (state.uncategorized_only) pills.push({ label: "Uncategorized Only", clear: () => { state.uncategorized_only = false; if (els.uncategorizedOnlyBtn) { els.uncategorizedOnlyBtn.setAttribute("aria-pressed", "false"); els.uncategorizedOnlyBtn.classList.remove("is-active"); } } });
  if (state.grouped) pills.push({ label: "Grouped Parts", clear: () => { state.grouped = false; if (els.groupedToggleBtn) { els.groupedToggleBtn.setAttribute("aria-pressed", "false"); els.groupedToggleBtn.classList.remove("is-active"); } syncModeBadgeCounts(); } });
  if (state.media_type) pills.push({ label: state.media_type === "video" ? "🎬 Videos" : "🖼️ Photos", clear: () => { state.media_type = ""; if (els.mediaTypeSeg) { for (const b of els.mediaTypeSeg.querySelectorAll("button")) b.classList.toggle("active", !b.dataset.media); } } });
  if (state.batch_num) pills.push({ label: `Batch #${state.batch_num}`, clear: () => { state.batch_num = ""; els.filterBatch.value = ""; } });
  if (state.date_from) pills.push({ label: `From: ${state.date_from}`, clear: () => { state.date_from = ""; els.filterDateFrom.value = ""; } });
  if (state.date_to) pills.push({ label: `To: ${state.date_to}`, clear: () => { state.date_to = ""; els.filterDateTo.value = ""; } });

  els.activeFiltersPills.innerHTML = "";
  els.activeFiltersPills.hidden = pills.length === 0;
  for (const p of pills) {
    const chip = document.createElement("button");
    chip.type = "button";
    chip.className = "active-filter-chip";
    chip.textContent = `${p.label} ✕`;
    chip.addEventListener("click", () => {
      p.clear();
      state.offset = 0;
      highlightActiveChips();
      loadSets();
    });
    els.activeFiltersPills.appendChild(chip);
  }
}

let activeSearch = null;
let searchTimer = null;

function cancelPendingSearch() {
  cancelSelectionRequest();
  if (selectionGrouped !== state.grouped) {
    selectionGrouped = state.grouped;
    state.selectedCards.clear();
  }
  updateBulkActionBar();
  clearTimeout(searchTimer);
  activeSearch?.abort();
  activeSearch = null;
}

async function loadSets() {
  cancelPendingSearch();
  const request = new AbortController();
  activeSearch = request;
  updateFiltersBadge();
  renderActiveFiltersPills();
  if (els.reshuffleBtn) {
    els.reshuffleBtn.hidden = state.sort !== "random" && state.sort !== "shuffle";
  }
  syncUrlFromState();
  els.resultsSummary.textContent = "Searching...";
  try {
    const resp = await fetch(buildSearchUrl(), { signal: request.signal });
    if (!resp.ok) {
      const errBody = await resp.json().catch(() => ({}));
      throw new Error(errBody.detail || `HTTP ${resp.status}`);
    }
    const data = await resp.json();
    if (request.signal.aborted) return;
    // Removing a multipart favorite can empty the last page.
    if (state.favorites_only && state.offset && state.offset >= data.total) {
      state.offset = Math.max(0, Math.ceil(data.total / state.limit) - 1) * state.limit;
      return loadSets();
    }
    state.total = data.total;
    if (data.seed) {
      state.seed = String(data.seed);
      syncUrlFromState();
    }
    displayedSearch = buildSearchUrl();
    state.currentItems = data.items || [];
    renderResults(data);
  } catch (err) {
    if (request.signal.aborted) return;
    els.resultsSummary.textContent = `Search error: ${err.message}`;
    showToast(err.message, "error");
  } finally {
    if (activeSearch === request) activeSearch = null;
  }
}

function renderResults(data) {
  const start = data.total === 0 ? 0 : data.offset + 1;
  const end = Math.min(data.total, data.offset + data.items.length);
  const isGrouped = data.grouped !== undefined ? Boolean(data.grouped) : Boolean(state.grouped);
  const summary = `Showing ${start}–${end} of ${data.total} ${isGrouped ? "grouped sets" : "batches"}`;
  els.resultsSummary.textContent = summary;
  els.resultsSummaryBottom.textContent = summary;
  renderPagination(els.paginationTop, data.total, data.limit, data.offset);
  renderPagination(els.paginationBottom, data.total, data.limit, data.offset);

  els.cardsContainer.innerHTML = "";
  els.cardsContainer.dataset.density = state.gridDensity;
  els.cardsContainer.classList.toggle("is-selecting", state.bulkSelectMode);

  if (!data.items.length) {
    const empty = document.createElement("div");
    empty.className = "empty-state";
    empty.textContent = "No matching photography sets found. Try adjusting your search or filters.";
    els.cardsContainer.appendChild(empty);
    updateBulkActionBar();
    return;
  }

  const fragment = document.createDocumentFragment();
  for (const item of data.items) {
    fragment.appendChild(createSetCard(item));
  }
  els.cardsContainer.appendChild(fragment);
  updateBulkActionBar();
}

function renderPagination(container, total, limit, offset) {
  container.innerHTML = "";
  if (total <= limit) return;

  const currentPage = Math.floor(offset / limit) + 1;
  const totalPages = Math.ceil(total / limit);

  const prevBtn = document.createElement("button");
  prevBtn.type = "button";
  prevBtn.className = "btn btn-xs";
  prevBtn.textContent = "← Prev";
  prevBtn.disabled = offset <= 0;
  prevBtn.addEventListener("click", () => {
    state.offset = Math.max(0, state.offset - state.limit);
    loadSets();
    window.scrollTo({ top: 0, behavior: "smooth" });
  });

  const info = document.createElement("span");
  info.className = "results-summary";
  info.textContent = `Page ${currentPage} / ${totalPages}`;

  const nextBtn = document.createElement("button");
  nextBtn.type = "button";
  nextBtn.className = "btn btn-xs";
  nextBtn.textContent = "Next →";
  nextBtn.disabled = offset + limit >= total;
  nextBtn.addEventListener("click", () => {
    state.offset = state.offset + state.limit;
    loadSets();
    window.scrollTo({ top: 0, behavior: "smooth" });
  });

  container.append(prevBtn, info, nextBtn);
}

function formatSlideDisplayLabel(cur) {
  if (!cur) return "";
  const rawLabel = String(cur.label || "").trim();
  const batchLbl = String(
    cur.batch_label || (cur.batch_num != null ? `Batch #${String(cur.batch_num).padStart(4, "0")}` : "")
  ).trim();
  if (batchLbl && rawLabel && !rawLabel.startsWith(batchLbl)) {
    return `${batchLbl} · ${rawLabel}`;
  }
  return rawLabel || batchLbl;
}

function findRenderedCardByGroupKey(groupKey) {
  for (const card of els.cardsContainer.querySelectorAll(".set-card")) {
    if (card.dataset.groupKey === String(groupKey)) return card;
  }
  return null;
}

function showFavoriteDate(meta, timestamp) {
  meta.querySelector(".favorite-date")?.remove();
  if (!timestamp) return;
  const date = new Date(timestamp);
  if (Number.isNaN(date.getTime())) return;
  const indicator = document.createElement("time");
  indicator.className = "favorite-date";
  indicator.dateTime = timestamp;
  indicator.textContent = `Favorited ${date.toLocaleDateString(undefined, { dateStyle: "medium" })}`;
  indicator.title = date.toLocaleString();
  meta.appendChild(indicator);
}

function syncCardFavoriteButtons(groupKey, isFav, timestamp) {
  for (const card of els.cardsContainer.querySelectorAll(".set-card")) {
    if (card.dataset.groupKey !== String(groupKey)) continue;
    if (timestamp !== undefined) showFavoriteDate(card.querySelector(".card-meta-line"), timestamp);
    for (const btn of card.querySelectorAll(".stage-fav-btn, .card-fav-header-btn")) {
      btn.classList.toggle("is-fav", isFav);
      btn.setAttribute("aria-pressed", isFav ? "true" : "false");
      btn.textContent = isFav ? "★" : "☆";
      btn.title = isFav ? "Remove from Favorites" : "Add to Favorites";
    }
  }
  if (state.lightbox.item && state.lightbox.item.set_group_key === groupKey && els.lightboxFavBtn) {
    els.lightboxFavBtn.classList.toggle("is-fav", isFav);
    els.lightboxFavBtn.textContent = isFav ? "★ Starred" : "☆ Favorite";
    els.lightboxFavBtn.setAttribute("aria-pressed", isFav ? "true" : "false");
  }
}

const pendingFavorites = new Set();

async function toggleGroupFavorite(item) {
  if (!item || !item.set_group_key) return;
  const gk = item.set_group_key;
  if (pendingFavorites.has(gk)) return;
  pendingFavorites.add(gk);
  const nextFav = !Boolean(item.is_favorite);
  item.is_favorite = nextFav;
  syncCardFavoriteButtons(gk, nextFav);

  try {
    const resp = await fetch("/api/sets/favorite", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ set_group_key: gk, is_favorite: nextFav }),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    for (const row of [item, ...state.currentItems, state.lightbox.item]) {
      if (row?.set_group_key !== gk) continue;
      row.is_favorite = Boolean(data.is_favorite);
      row.favorited_at = data.favorited_at;
    }
    syncCardFavoriteButtons(gk, item.is_favorite, item.favorited_at);
    if (els.favoritesCountBadge) {
      const cur = parseInt(els.favoritesCountBadge.textContent || "0", 10) || 0;
      els.favoritesCountBadge.textContent = String(Math.max(0, cur + (item.is_favorite ? 1 : -1)));
    }
    showToast(item.is_favorite ? "Added set to Favorites" : "Removed from Favorites", "success");
    loadFacets();
    if (state.favorites_only || state.sort === "recently_favorited") {
      if (item.is_favorite) state.offset = 0;
      loadSets();
    }
  } catch (err) {
    item.is_favorite = !nextFav;
    syncCardFavoriteButtons(gk, item.is_favorite);
    showToast(`Failed toggling favorite: ${err.message}`, "error");
  } finally {
    pendingFavorites.delete(gk);
  }
}

let selectionRequest = null;
let selectionGrouped = false;
let displayedSearch = "";

function cancelSelectionRequest() {
  selectionRequest?.abort();
  selectionRequest = null;
}

function selectedGroupKeys() {
  return [...new Set(Array.from(state.selectedCards.values(), card => card.set_group_key))];
}

function selectionCard(item, batches = null) {
  const batchIds = item.batch_ids || [...new Set(item.parts.map(p => p.batch_id).filter(id => id != null))];
  return {
    set_group_key: item.set_group_key, total_files: item.total_files, part_count: item.part_count,
    batchIds, volumes: batches ? batchIds.flatMap(id => batches[id]) : item.volumes,
  };
}

function selectionTotals() {
  let files = 0, parts = 0, bytes = 0, unknown = 0, missingBatch = false;
  const batches = new Set(), covered = new Set(), volumes = new Set(), links = new Set();
  for (const item of state.selectedCards.values()) {
    files += item.total_files;
    parts += item.part_count;
    if (!item.batchIds.length) missingBatch = true;
    for (const id of item.batchIds) batches.add(id);
    for (const volume of item.volumes) {
      if (volumes.has(volume.id)) continue;
      volumes.add(volume.id);
      covered.add(volume.batch_id);
      if (volume.size_bytes == null) unknown++;
      else bytes += volume.size_bytes;
      if (volume.web_link) links.add(volume.web_link);
    }
  }
  const partial = missingBatch || unknown > 0 || covered.size < batches.size;
  return {files, parts, bytes, partial, unknown, batches: batches.size, volumes: volumes.size, links};
}

async function selectAllResults() {
  cancelSelectionRequest();
  const request = selectionRequest = new AbortController();
  const url = buildSearchUrl();
  updateBulkActionBar();
  try {
    const response = await fetch(url + "&selection=true", {signal: request.signal});
    if (!response.ok) throw new Error(`Could not select all results (HTTP ${response.status})`);
    const data = await response.json();
    if (request.signal.aborted || url !== buildSearchUrl()) return;
    state.selectedCards = new Map(data.items.map(item => [item.card_key, selectionCard(item, data.batches)]));
    toggleBulkSelectMode(true);
  } catch (error) {
    if (!request.signal.aborted) showToast(error.message, "error");
  } finally {
    if (request === selectionRequest) {
      selectionRequest = null;
      updateBulkActionBar();
    }
  }
}

function updateBulkActionBar() {
  const count = state.selectedCards.size;
  els.bulkSelectToggleBtn.setAttribute("aria-pressed", String(state.bulkSelectMode));
  els.bulkSelectToggleBtn.classList.toggle("is-active", state.bulkSelectMode);
  els.bulkSelectToggleBtn.textContent = state.bulkSelectMode ? `☑ Selecting (${count})` : "☑ Select";
  els.bulkActionBar.hidden = !state.bulkSelectMode || state.activeTab !== "archive";
  if (els.bulkActionBar.hidden) return;
  const totals = selectionTotals();
  const groups = selectedGroupKeys().length;
  const number = (n, label) => `${n.toLocaleString()} ${label}${n === 1 ? "" : label === "batch" ? "es" : "s"}`;
  els.bulkSelectedCount.textContent = `${count.toLocaleString()} selected`;
  els.bulkStorage.textContent = !count ? "" : totals.volumes === totals.unknown
    ? "Size unavailable" : `${totals.partial ? "At least " : ""}${formatBytes(totals.bytes)}`;
  els.bulkStorage.title = `${totals.bytes.toLocaleString()} known bytes`;
  els.bulkTotals.textContent = count ? [
    number(totals.files, "file"), number(totals.parts, "part"), number(groups, "group"),
    number(totals.batches, "batch"), number(totals.volumes, "volume"), number(totals.links.size, "link"),
  ].join(" · ") : "Select cards or choose all matching results";
  els.bulkSelectAllBtn.textContent = selectionRequest ? "Selecting…" : `Select all results (${state.total.toLocaleString()})`;
  const stale = displayedSearch !== buildSearchUrl();
  els.bulkSelectAllBtn.disabled = !!selectionRequest || stale || !state.total;
  els.bulkSelectPageBtn.disabled = stale || !state.currentItems.length;
  els.bulkClearSelectionBtn.disabled = !count && !selectionRequest;
  els.bulkActionBar.querySelector(".bulk-bar-actions").hidden = !count;
  els.bulkActionBar.querySelector("#bulkScope").hidden = !count;
  els.bulkCopyLinksBtn.disabled = !!selectionRequest || !totals.links.size;
  for (const btn of els.bulkActionBar.querySelectorAll(".bulk-bar-actions button")) {
    if (btn !== els.bulkCopyLinksBtn) btn.disabled = !!selectionRequest;
  }
}

function toggleBulkSelectMode(forceVal = null) {
  cancelSelectionRequest();
  state.bulkSelectMode = forceVal !== null ? Boolean(forceVal) : !state.bulkSelectMode;
  if (!state.bulkSelectMode) {
    state.selectedCards.clear();
  }
  if (els.cardsContainer) {
    els.cardsContainer.classList.toggle("is-selecting", state.bulkSelectMode);
    for (const card of els.cardsContainer.querySelectorAll(".set-card")) {
      const selected = state.selectedCards.has(card.dataset.cardKey);
      card.classList.toggle("is-selected", selected);
      const chk = card.querySelector(".card-select-chk");
      if (chk) {
        chk.setAttribute("aria-pressed", String(selected));
        chk.textContent = selected ? "✓" : "";
      }
    }
  }
  updateBulkActionBar();
}

function toggleCardSelection(item, cardEl) {
  if (!item || displayedSearch !== buildSearchUrl()) return;
  cancelSelectionRequest();
  const gk = item.card_key;
  const nowSel = !state.selectedCards.has(gk);
  if (nowSel) {
    state.selectedCards.set(gk, selectionCard(item));
  } else {
    state.selectedCards.delete(gk);
  }
  if (cardEl) {
    cardEl.classList.toggle("is-selected", nowSel);
    const chk = cardEl.querySelector(".card-select-chk");
    if (chk) {
      chk.setAttribute("aria-pressed", String(nowSel));
      chk.textContent = nowSel ? "✓" : "";
    }
  }
  updateBulkActionBar();
}

function _syncEditSetAliasOffer() {
  if (!els.editSetSaveAliasWrap || !els.editSetSaveAliasLabel || !els.editSetCreator) return;
  const oldClean = (state.editingOldCreator || "").trim();
  const newClean = (els.editSetCreator.value || "").trim();
  const oldNorm = oldClean.replace(/^#+/, "").trim().toLowerCase();
  const newNorm = newClean.replace(/^#+/, "").trim().toLowerCase();
  const showOffer = Boolean(oldNorm && newNorm && oldNorm !== newNorm && newNorm !== "uncategorized");
  els.editSetSaveAliasWrap.hidden = !showOffer;
  if (showOffer) {
    els.editSetSaveAliasLabel.textContent = `Remember "${oldClean}" as alias → "${newClean.startsWith("#") ? newClean : "#" + newClean}"`;
  } else if (els.editSetSaveAliasChk) {
    els.editSetSaveAliasChk.checked = false;
  }
}

function openEditSetModal(item) {
  if (!els.editSetModal || !item) return;
  state.editingGroupKey = item.set_group_key;
  state.editingOldCreator = item.creator_name || "";
  if (els.editSetGroupSubtitle) {
    els.editSetGroupSubtitle.textContent = `Updates all ${item.part_count || 1} part(s) in group "${item.set_group_key}" cleanly.`;
  }
  if (els.editSetCreator) els.editSetCreator.value = item.creator_name || "";
  if (els.editSetSaveAliasChk) els.editSetSaveAliasChk.checked = false;
  if (els.editSetSaveAliasWrap) els.editSetSaveAliasWrap.hidden = true;
  if (els.editSetCaption) els.editSetCaption.value = item.caption || item.catalog_caption || "";
  if (els.editSetTags) els.editSetTags.value = item.all_tags || "";
  els.editSetModal.hidden = false;
  if (els.editSetCreator) els.editSetCreator.focus();
}

function closeEditSetModal() {
  if (els.editSetModal) els.editSetModal.hidden = true;
  if (!els.thumbLightboxModal.hidden) els.lightboxEditBtn.focus();
}

function openBulkEditModal() {
  if (!els.bulkEditModal || !state.selectedCards.size) return;
  if (els.bulkEditSubtitle) {
    els.bulkEditSubtitle.textContent = `Applying changes to ${selectedGroupKeys().length} selected set group(s). Leave blank to keep existing values.`;
  }
  if (els.bulkEditCreator) els.bulkEditCreator.value = "";
  if (els.bulkEditAddTags) els.bulkEditAddTags.value = "";
  if (els.bulkEditReplaceTags) els.bulkEditReplaceTags.value = "";
  els.bulkEditModal.hidden = false;
}

function closeBulkEditModal() {
  if (els.bulkEditModal) els.bulkEditModal.hidden = true;
}

function createSetCard(item) {
  const gk = String(item.set_group_key || "");
  const cardKey = String(item.card_key || gk);
  const card = document.createElement("article");
  card.className = "set-card";
  card.dataset.groupKey = gk;
  card.dataset.cardKey = cardKey;
  const isSelected = state.selectedCards.has(cardKey);
  if (isSelected) card.classList.add("is-selected");

  const selectBtn = document.createElement("button");
  selectBtn.type = "button";
  selectBtn.className = "card-select-chk";
  selectBtn.setAttribute("aria-label", "Select set for bulk actions");
  selectBtn.setAttribute("aria-pressed", isSelected ? "true" : "false");
  selectBtn.textContent = isSelected ? "✓" : "";
  selectBtn.addEventListener("click", (e) => {
    e.stopPropagation();
    toggleCardSelection(item, card);
  });
  card.appendChild(selectBtn);

  card.addEventListener("click", (e) => {
    if (!state.bulkSelectMode) return;
    if (e.target.closest("a, button, input, details, summary, .carousel-scrub")) return;
    toggleCardSelection(item, card);
  });

  const header = document.createElement("div");
  header.className = "card-header";
  const titleRow = document.createElement("div");
  titleRow.className = "card-title-row";

  const creatorBadge = document.createElement("span");
  if (item.creator_name) {
    creatorBadge.className = "creator-badge";
    creatorBadge.textContent = item.creator_name;
    creatorBadge.title = "Click to filter by this creator";
    creatorBadge.addEventListener("click", () => {
      state.creator = item.creator_name;
      els.filterCreator.value = item.creator_name;
      state.offset = 0;
      loadSets();
      highlightActiveChips();
    });
  } else {
    creatorBadge.className = "creator-badge uncat";
    creatorBadge.textContent = "Uncategorized";
  }
  titleRow.appendChild(creatorBadge);

  const editBtn = document.createElement("button");
  editBtn.type = "button";
  editBtn.className = "btn btn-xs card-edit-btn";
  editBtn.title = "Edit creator name, caption & tags";
  editBtn.setAttribute("aria-label", "Edit set metadata");
  editBtn.textContent = "✎";
  editBtn.addEventListener("click", (e) => {
    e.stopPropagation();
    openEditSetModal(item);
  });
  titleRow.appendChild(editBtn);

  const headerFavBtn = document.createElement("button");
  headerFavBtn.type = "button";
  headerFavBtn.className = `btn btn-xs card-fav-header-btn ${item.is_favorite ? "is-fav" : ""}`.trim();
  headerFavBtn.setAttribute("aria-label", "Toggle Favorite");
  headerFavBtn.setAttribute("aria-pressed", item.is_favorite ? "true" : "false");
  headerFavBtn.title = item.is_favorite ? "Remove from Favorites" : "Add to Favorites";
  headerFavBtn.textContent = item.is_favorite ? "★" : "☆";
  headerFavBtn.addEventListener("click", (e) => {
    e.stopPropagation();
    toggleGroupFavorite(item);
  });
  titleRow.appendChild(headerFavBtn);

  if (item.refcode_code) {
    const sy = document.createElement("span");
    sy.className = "refcode-badge";
    sy.textContent = item.refcode_code;
    sy.addEventListener("click", () => copyText(item.refcode_code, `Copied ${item.refcode_code}`));
    titleRow.appendChild(sy);
  }

  const metaBadges = document.createElement("div");
  metaBadges.className = "meta-badges";
  const bNums = item.batch_nums || [];
  if (bNums.length > 3) {
    const firstB = String(bNums[0]).padStart(4, "0");
    const lastB = String(bNums[bNums.length - 1]).padStart(4, "0");
    const isExp = state.expandedBatchKeys.has(cardKey);
    const collapseBtn = document.createElement("button");
    collapseBtn.type = "button";
    collapseBtn.className = "badge batch-collapse-btn";
    collapseBtn.textContent = isExp
      ? `Batches (${bNums.length}) ▴`
      : `Batch #${firstB}–#${lastB} (${bNums.length}) ▾`;
    collapseBtn.setAttribute("aria-expanded", String(isExp));
    const extraWrap = document.createElement("span");
    extraWrap.className = "batch-extra-wrap";
    extraWrap.hidden = !isExp;
    for (const bnum of bNums) {
      const b = document.createElement("span");
      b.className = "badge batch";
      b.textContent = `Batch #${String(bnum).padStart(4, "0")}`;
      extraWrap.appendChild(b);
    }
    collapseBtn.addEventListener("click", () => {
      const next = extraWrap.hidden;
      extraWrap.hidden = !next;
      collapseBtn.setAttribute("aria-expanded", String(next));
      collapseBtn.textContent = next
        ? `Batches (${bNums.length}) ▴`
        : `Batch #${firstB}–#${lastB} (${bNums.length}) ▾`;
      if (next) state.expandedBatchKeys.add(cardKey);
      else state.expandedBatchKeys.delete(cardKey);
    });
    metaBadges.append(collapseBtn, extraWrap);
  } else {
    for (const bnum of bNums) {
      const b = document.createElement("span");
      b.className = "badge batch";
      b.textContent = `Batch #${String(bnum).padStart(4, "0")}`;
      metaBadges.appendChild(b);
    }
  }

  const srcBadge = document.createElement("span");
  srcBadge.className = "badge";
  srcBadge.textContent = item.source_site || "telegram";
  metaBadges.appendChild(srcBadge);

  if (item.source_site === "telegram" && item.source_channel_id) {
    const chBtn = document.createElement("button");
    chBtn.type = "button";
    chBtn.className = "badge channel-pill";
    chBtn.textContent = item.source_channel_title || `Channel ${item.source_channel_id}`;
    chBtn.title = "Filter Archive Browser to this channel";
    chBtn.addEventListener("click", () => {
      state.source_channel_id = String(item.source_channel_id);
      if (els.archiveChannelSelect) els.archiveChannelSelect.value = state.source_channel_id;
      state.offset = 0;
      loadSets();
    });
    metaBadges.appendChild(chBtn);
  }

  header.append(titleRow, metaBadges);
  card.appendChild(header);

  const metaLine = document.createElement("div");
  metaLine.className = "card-meta-line";
  const dateText =
    item.earliest_date && item.latest_date && item.earliest_date !== item.latest_date
      ? `${item.earliest_date} → ${item.latest_date}`
      : item.latest_date || item.earliest_date || "Unknown date";
  const totalVolBytes = Number(item.total_size_bytes) || (item.volumes || []).reduce((sum, v) => sum + (Number(v.size_bytes) || 0), 0);
  const sizeBit = totalVolBytes > 0 ? `<span>${formatBytes(totalVolBytes)}</span>` : "";
  metaLine.innerHTML = `
    <span>${escapeHtml(dateText)}</span>
    <span>${item.total_files} files</span>
    <span>${item.part_count} ${item.part_count === 1 ? "part" : "parts"}</span>
    ${sizeBit}
  `;
  showFavoriteDate(metaLine, item.favorited_at);
  card.appendChild(metaLine);

  if (item.source_post_url || (item.source_site !== "telegram" && item.source_url && /^https?:\/\//i.test(item.source_url))) {
    const srcRow = document.createElement("div");
    srcRow.className = "source-links-row";
    if (item.source_post_url) {
      const origWeb = document.createElement("a");
      origWeb.className = "btn btn-xs btn-secondary";
      origWeb.href = item.source_post_url;
      origWeb.target = "_blank";
      origWeb.rel = "noopener noreferrer";
      origWeb.textContent = "↗ Original Post";
      srcRow.appendChild(origWeb);
      if (item.source_post_app_url) {
        const origApp = document.createElement("a");
        origApp.className = "btn btn-xs";
        origApp.href = item.source_post_app_url;
        origApp.textContent = "App";
        srcRow.appendChild(origApp);
      }
    } else if (item.source_url && /^https?:\/\//i.test(item.source_url)) {
      const srcLink = document.createElement("a");
      srcLink.className = "btn btn-xs btn-secondary";
      srcLink.href = item.source_url;
      srcLink.target = "_blank";
      srcLink.rel = "noopener noreferrer";
      srcLink.textContent = "🔗 Open Source";
      srcRow.appendChild(srcLink);
    }
    card.appendChild(srcRow);
  }

  const slides = (item.thumbs || []).filter((t) => t && t.url).map((t) => ({ ...t }));
  if (slides.length) {
    const carousel = document.createElement("div");
    carousel.className = "card-thumb-carousel";

    const stage = document.createElement("div");
    stage.className = "card-thumb-stage";

    const mediaBadge = document.createElement("span");
    mediaBadge.className = "thumb-media-badge";
    mediaBadge.hidden = true;

    const topRightOverlays = document.createElement("div");
    topRightOverlays.className = "card-stage-top-right";

    const stageFavBtn = document.createElement("button");
    stageFavBtn.type = "button";
    stageFavBtn.className = `stage-icon-btn stage-fav-btn ${item.is_favorite ? "is-fav" : ""}`.trim();
    stageFavBtn.setAttribute("aria-label", "Toggle Favorite");
    stageFavBtn.setAttribute("aria-pressed", item.is_favorite ? "true" : "false");
    stageFavBtn.title = item.is_favorite ? "Remove from Favorites" : "Add to Favorites";
    stageFavBtn.textContent = item.is_favorite ? "★" : "☆";
    stageFavBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      toggleGroupFavorite(item);
    });

    const stageExpandBtn = document.createElement("button");
    stageExpandBtn.type = "button";
    stageExpandBtn.className = "stage-icon-btn stage-lightbox-btn";
    stageExpandBtn.setAttribute("aria-label", "Open full-screen viewer");
    stageExpandBtn.title = "Open full-screen viewer";
    stageExpandBtn.innerHTML =
      '<svg viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M9.5 2.5H13.5V6.5M6.5 13.5H2.5V9.5M13.5 2.5L9 7M2.5 13.5L7 9"/></svg>';
    stageExpandBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      openThumbLightbox(
        slides,
        activeIdx,
        item.creator_name || item.refcode_code || item.caption || "Archive Preview",
        item
      );
    });

    topRightOverlays.append(stageFavBtn, stageExpandBtn);

    const img = document.createElement("img");
    img.className = "card-thumb-img";
    img.loading = "lazy";
    img.decoding = "async";
    img.dataset.loading = "1";

    const prevBtn = document.createElement("button");
    prevBtn.type = "button";
    prevBtn.className = "carousel-btn prev";
    prevBtn.setAttribute("aria-label", "Previous preview");
    prevBtn.textContent = "‹";

    const nextBtn = document.createElement("button");
    nextBtn.type = "button";
    nextBtn.className = "carousel-btn next";
    nextBtn.setAttribute("aria-label", "Next preview");
    nextBtn.textContent = "›";

    const scrubWrap = document.createElement("div");
    scrubWrap.className = "carousel-scrub-wrap";
    const scrubInput = document.createElement("input");
    scrubInput.type = "range";
    scrubInput.className = "carousel-scrub";
    scrubInput.min = "1";
    scrubInput.max = String(slides.length);
    scrubInput.value = "1";
    scrubInput.setAttribute("aria-label", "Jump to preview slide");
    scrubWrap.appendChild(scrubInput);

    const footer = document.createElement("div");
    footer.className = "carousel-footer";
    const counter = document.createElement("span");
    counter.className = "carousel-counter";
    const slideLabel = document.createElement("span");
    slideLabel.className = "carousel-slide-label";
    footer.append(counter, slideLabel);

    let activeIdx = Math.max(0, Math.min(slides.length - 1, state.cardSlideIndices.get(cardKey) || 0));
    let scrubTimer = null;
    const prefetched = new Set();

    const applySlideMediaBadge = (cur) => {
      if (cur.media_type === "video") {
        mediaBadge.textContent = "🎬 Video";
        mediaBadge.className = "thumb-media-badge is-video";
        mediaBadge.hidden = false;
      } else if (cur.media_type === "image") {
        mediaBadge.textContent = "🖼️ Photo";
        mediaBadge.className = "thumb-media-badge is-photo";
        mediaBadge.hidden = false;
      } else {
        mediaBadge.hidden = true;
      }
    };

    const renderActiveSlide = (deferImgLoad = false) => {
      if (!slides.length) {
        carousel.remove();
        return;
      }
      activeIdx = ((activeIdx % slides.length) + slides.length) % slides.length;
      state.cardSlideIndices.set(cardKey, activeIdx);
      const cur = slides[activeIdx];
      const isMulti = slides.length > 1;
      prevBtn.hidden = !isMulti;
      nextBtn.hidden = !isMulti;
      footer.hidden = !isMulti;
      scrubWrap.hidden = slides.length < 6;
      scrubInput.max = String(slides.length);
      scrubInput.value = String(activeIdx + 1);

      applySlideMediaBadge(cur);
      const typeLabel = cur.media_type === "video" ? "Video" : cur.media_type === "image" ? "Photo" : "Preview";
      const displaySlideLbl = formatSlideDisplayLabel(cur);
      img.alt = displaySlideLbl || `${typeLabel} preview`;
      img.title = isMulti
        ? `${displaySlideLbl || typeLabel} (${activeIdx + 1}/${slides.length}) — click to enlarge`
        : (displaySlideLbl ? `${displaySlideLbl} — click to enlarge` : "Click to enlarge");
      counter.textContent = `${activeIdx + 1} / ${slides.length}`;
      slideLabel.textContent = displaySlideLbl;

      if (scrubTimer) {
        clearTimeout(scrubTimer);
        scrubTimer = null;
      }
      const applySrc = () => {
        if (img.src !== new URL(cur.url, window.location.origin).href) {
          img.dataset.loading = "1";
          img.src = cur.url;
          if (img.complete && img.naturalWidth > 0) img.dataset.loading = "0";
        }
      };
      if (deferImgLoad) {
        scrubTimer = setTimeout(() => {
          scrubTimer = null;
          if (slides[activeIdx] === cur) applySrc();
        }, 45);
      } else {
        applySrc();
      }
    };

    img.addEventListener("load", () => {
      img.dataset.loading = "0";
      if (slides.length > 1) {
        const nextUrl = slides[(activeIdx + 1) % slides.length]?.url;
        if (nextUrl && !prefetched.has(nextUrl)) {
          prefetched.add(nextUrl);
          const pre = new Image();
          pre.src = nextUrl;
        }
      }
    });

    img.addEventListener("error", () => {
      slides.splice(activeIdx, 1);
      if (!slides.length) {
        carousel.remove();
        return;
      }
      if (activeIdx >= slides.length) activeIdx = 0;
      renderActiveSlide();
    });

    prevBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      activeIdx -= 1;
      renderActiveSlide();
    });
    nextBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      activeIdx += 1;
      renderActiveSlide();
    });
    scrubInput.addEventListener("click", (e) => e.stopPropagation());
    scrubInput.addEventListener("input", (e) => {
      e.stopPropagation();
      activeIdx = Math.max(0, Number(scrubInput.value || 1) - 1);
      renderActiveSlide(true);
    });
    scrubInput.addEventListener("change", (e) => {
      e.stopPropagation();
      activeIdx = Math.max(0, Number(scrubInput.value || 1) - 1);
      renderActiveSlide(false);
    });
    img.addEventListener("click", (e) => {
      if (state.bulkSelectMode) return;
      e.stopPropagation();
      openThumbLightbox(
        slides,
        activeIdx,
        item.creator_name || item.refcode_code || item.caption || "Archive Preview",
        item
      );
    });

    stage.append(mediaBadge, topRightOverlays, prevBtn, img, nextBtn);
    carousel.append(stage, scrubWrap, footer);
    renderActiveSlide();
    card.appendChild(carousel);
  } else {
    const emptyStage = document.createElement("div");
    emptyStage.className = "card-empty-stage";
    emptyStage.innerHTML = `<svg width="38" height="38" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linejoin="round" aria-hidden="true">
      <path d="M2 6h8l2 2h10v12H2zM2 10h20"/></svg><span>No preview thumbnails</span>`;
    const topRightOverlays = document.createElement("div");
    topRightOverlays.className = "card-stage-top-right";
    const stageFavBtn = document.createElement("button");
    stageFavBtn.type = "button";
    stageFavBtn.className = `stage-icon-btn stage-fav-btn ${item.is_favorite ? "is-fav" : ""}`.trim();
    stageFavBtn.setAttribute("aria-label", "Toggle Favorite");
    stageFavBtn.setAttribute("aria-pressed", item.is_favorite ? "true" : "false");
    stageFavBtn.textContent = item.is_favorite ? "★" : "☆";
    stageFavBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      toggleGroupFavorite(item);
    });
    topRightOverlays.appendChild(stageFavBtn);
    emptyStage.appendChild(topRightOverlays);
    card.appendChild(emptyStage);
  }

  const displayCaption = item.catalog_caption || item.caption;
  if (displayCaption) {
    const capWrap = document.createElement("div");
    capWrap.className = "caption-wrap";
    const capBox = document.createElement("div");
    const isLong = displayCaption.length > 135 || (displayCaption.match(/\n/g) || []).length >= 3;
    const isExp = state.expandedCaptionKeys.has(cardKey);
    capBox.className = `caption-box ${isLong && !isExp ? "is-clamped" : ""}`.trim();
    capBox.textContent = displayCaption;
    capWrap.appendChild(capBox);
    if (isLong) {
      const moreBtn = document.createElement("button");
      moreBtn.type = "button";
      moreBtn.className = "caption-more-btn";
      moreBtn.textContent = isExp ? "less" : "more";
      moreBtn.addEventListener("click", () => {
        const clamped = capBox.classList.toggle("is-clamped");
        moreBtn.textContent = clamped ? "more" : "less";
        if (clamped) state.expandedCaptionKeys.delete(cardKey);
        else state.expandedCaptionKeys.add(cardKey);
      });
      capWrap.appendChild(moreBtn);
    }
    card.appendChild(capWrap);
  }

  const tags = (item.all_tags || "").split(/\s+/).filter((t) => t.startsWith("#") && t.length > 1);
  if (tags.length) {
    const tagRow = document.createElement("div");
    tagRow.className = "tag-row";
    for (const t of tags) {
      const tp = document.createElement("button");
      tp.type = "button";
      tp.className = "tag-pill";
      tp.textContent = t;
      tp.addEventListener("click", () => {
        state.tag = t;
        els.filterTag.value = t;
        state.offset = 0;
        loadSets();
        highlightActiveChips();
      });
      tagRow.appendChild(tp);
    }
    card.appendChild(tagRow);
  }

  const volumes = item.volumes || [];
  if (volumes.length) {
    const volSection = document.createElement("div");
    volSection.className = "volumes-section";
    const totalBytesVol = volumes.reduce((sum, v) => sum + (Number(v.size_bytes) || 0), 0);
    const sizeText = totalBytesVol > 0 ? ` · ${formatBytes(totalBytesVol)}` : "";
    const volExpanded = state.expandedVolumeKeys.has(cardKey);

    const volHeader = document.createElement("div");
    volHeader.className = "volumes-header";

    const volToggle = document.createElement("button");
    volToggle.type = "button";
    volToggle.className = "volumes-toggle";
    volToggle.setAttribute("aria-expanded", volExpanded ? "true" : "false");

    const toggleMain = document.createElement("span");
    toggleMain.className = "volumes-toggle-main";
    const chevronSpan = document.createElement("span");
    chevronSpan.className = "volumes-chevron";
    chevronSpan.setAttribute("aria-hidden", "true");
    chevronSpan.textContent = volExpanded ? "▾" : "▸";
    const toggleLabel = document.createElement("span");
    toggleLabel.className = "volumes-toggle-text";
    toggleLabel.textContent = `Archive Volumes (${volumes.length})${sizeText}`;
    toggleMain.append(chevronSpan, toggleLabel);

    const toggleHint = document.createElement("span");
    toggleHint.className = "volumes-toggle-hint";
    toggleHint.textContent = volExpanded ? "Hide" : "Show";
    volToggle.append(toggleMain, toggleHint);

    const volActions = document.createElement("div");
    volActions.className = "volumes-actions";
    const copyPwdSmall = document.createElement("button");
    copyPwdSmall.type = "button";
    copyPwdSmall.className = "btn btn-xs";
    copyPwdSmall.textContent = "🔑 Copy 7z Password";
    copyPwdSmall.addEventListener("click", copyZipPassword);
    volActions.appendChild(copyPwdSmall);

    const linkedUrls = volumes.map((v) => v.web_link).filter(Boolean);
    if (linkedUrls.length) {
      const copyAllBtn = document.createElement("button");
      copyAllBtn.type = "button";
      copyAllBtn.className = "btn btn-xs btn-primary";
      copyAllBtn.textContent = `📋 Copy All Links (${linkedUrls.length})`;
      copyAllBtn.addEventListener("click", () =>
        copyText(linkedUrls.join("\n"), `Copied ${linkedUrls.length} Telegram link(s)!`)
      );
      volActions.appendChild(copyAllBtn);
    }
    volHeader.append(volToggle, volActions);
    volSection.appendChild(volHeader);

    const makeBtnContent = (el, icon, label) => {
      if (icon) {
        const iconSpan = document.createElement("span");
        iconSpan.className = "btn-icon";
        iconSpan.setAttribute("aria-hidden", "true");
        iconSpan.textContent = icon;
        const textSpan = document.createElement("span");
        textSpan.textContent = label;
        el.append(iconSpan, document.createTextNode(" "), textSpan);
      } else {
        el.textContent = label;
      }
      return el;
    };

    const volDrawer = document.createElement("div");
    volDrawer.className = "volumes-drawer";
    volDrawer.hidden = !volExpanded;
    if (volExpanded) volSection.classList.add("is-expanded");

    const volList = document.createElement("div");
    volList.className = "volume-list";
    for (const vol of volumes) {
      const row = document.createElement("div");
      row.className = "volume-row";
      const left = document.createElement("div");
      left.className = "volume-meta";
      const nameSpan = document.createElement("span");
      nameSpan.className = "volume-name";
      nameSpan.textContent = vol.volume_name;
      left.appendChild(nameSpan);
      if (vol.size_bytes) {
        const sizeSpan = document.createElement("span");
        sizeSpan.className = "volume-size";
        sizeSpan.textContent = formatBytes(vol.size_bytes);
        left.appendChild(sizeSpan);
      }

      const btns = document.createElement("div");
      btns.className = "volume-btns";
      if (vol.web_link) {
        const openWeb = document.createElement("a");
        openWeb.className = "btn btn-xs btn-primary";
        openWeb.href = vol.web_link;
        openWeb.target = "_blank";
        openWeb.rel = "noopener noreferrer";
        makeBtnContent(openWeb, "", "Open in Telegram");
        btns.appendChild(openWeb);
      } else {
        const unlinked = document.createElement("span");
        unlinked.className = "badge";
        unlinked.textContent = "Link not synced";
        btns.appendChild(unlinked);
      }
      if (vol.telegram_msg_id || vol.mirror_msg_id) {
        const dlBtn = document.createElement("a");
        dlBtn.className = "btn btn-xs";
        dlBtn.href = vol.id
          ? `/api/volumes/${encodeURIComponent(vol.id)}/download`
          : `/api/volumes/by-name/${encodeURIComponent(vol.volume_name)}/download`;
        dlBtn.title = "Download volume (primary channel first, auto-fallback to mirror)";
        makeBtnContent(dlBtn, "⬇", "Download");
        btns.appendChild(dlBtn);
      }
      if (vol.mirror_web_link) {
        const openMirror = document.createElement("a");
        openMirror.className = "btn btn-xs";
        openMirror.href = vol.mirror_web_link;
        openMirror.target = "_blank";
        openMirror.rel = "noopener noreferrer";
        openMirror.title = "Open mirrored copy in second backup channel";
        makeBtnContent(openMirror, "🪞", "Mirror");
        btns.appendChild(openMirror);
      }
      if (vol.web_link) {
        const copyBtn = document.createElement("button");
        copyBtn.type = "button";
        copyBtn.className = "btn btn-xs";
        makeBtnContent(copyBtn, "", "Copy Link");
        copyBtn.addEventListener("click", () => copyText(vol.web_link, `Copied ${vol.volume_name} link!`));
        btns.appendChild(copyBtn);

        if (vol.tg_link) {
          const openApp = document.createElement("a");
          openApp.className = "btn btn-xs";
          openApp.href = vol.tg_link;
          makeBtnContent(openApp, "", "App");
          btns.appendChild(openApp);
        }
      }
      row.append(left, btns);
      volList.appendChild(row);
    }

    volToggle.addEventListener("click", () => {
      const expanded = volDrawer.hidden;
      volDrawer.hidden = !expanded;
      volToggle.setAttribute("aria-expanded", expanded ? "true" : "false");
      chevronSpan.textContent = expanded ? "▾" : "▸";
      toggleHint.textContent = expanded ? "Hide" : "Show";
      volSection.classList.toggle("is-expanded", expanded);
      if (expanded) state.expandedVolumeKeys.add(cardKey);
      else state.expandedVolumeKeys.delete(cardKey);
    });

    volDrawer.appendChild(volList);
    volSection.appendChild(volDrawer);
    card.appendChild(volSection);
  }

  const parts = item.parts || [];
  if (parts.length) {
    const details = document.createElement("details");
    details.className = "parts-details";
    const summary = document.createElement("summary");
    summary.textContent = `Folders & Message IDs (${parts.length})`;
    details.appendChild(summary);
    const ul = document.createElement("ul");
    ul.className = "parts-list";
    for (const p of parts) {
      const li = document.createElement("li");
      li.className = "parts-list-item";
      const labelSpan = document.createElement("span");
      labelSpan.className = "part-label";
      labelSpan.textContent = p.local_path
        ? `[local · ${p.file_count} files] ${p.local_path}`
        : `[msg ${p.first_msg_id}–${p.last_msg_id} · ${p.file_count} files] ${p.folder_name}`;
      li.appendChild(labelSpan);

      if (p.source_post_url || (item.source_site !== "telegram" && p.source_url && /^https?:\/\//i.test(p.source_url))) {
        const jumpWrap = document.createElement("span");
        jumpWrap.className = "part-jump-links";
        if (p.source_post_url) {
          const pWeb = document.createElement("a");
          pWeb.className = "part-jump-link";
          pWeb.href = p.source_post_url;
          pWeb.target = "_blank";
          pWeb.rel = "noopener noreferrer";
          pWeb.textContent = "Original Post";
          jumpWrap.appendChild(pWeb);
          if (p.source_post_app_url) {
            const pApp = document.createElement("a");
            pApp.className = "part-jump-link";
            pApp.href = p.source_post_app_url;
            pApp.textContent = "App";
            jumpWrap.appendChild(pApp);
          }
        } else if (p.source_url && /^https?:\/\//i.test(p.source_url)) {
          const pSrc = document.createElement("a");
          pSrc.className = "part-jump-link";
          pSrc.href = p.source_url;
          pSrc.target = "_blank";
          pSrc.rel = "noopener noreferrer";
          pSrc.textContent = "Source";
          jumpWrap.appendChild(pSrc);
        }
        li.appendChild(jumpWrap);
      }
      ul.appendChild(li);
    }
    details.appendChild(ul);
    card.appendChild(details);
  }

  return card;
}

// ---------- Providers & Dynamic Site Tabs (Phase 3) ----------

async function loadProviders() {
  const resp = await fetch("/api/providers");
  if (!resp.ok) return;
  const data = await resp.json();
  state.providers = data.providers || [];
  renderNavTabs();
}

async function loadTelegramChannels() {
  const resp = await fetch("/api/telegram/channels");
  if (!resp.ok) return;
  const data = await resp.json();
  state.tgChannels = data.channels || [];
}

async function loadTelegramDialogs() {
  const resp = await fetch("/api/telegram/dialogs");
  if (!resp.ok) return;
  const data = await resp.json();
  state.tgDialogs = data.dialogs || [];
  state.tgDc = data.dc || {};
  state.tgDialogsRefreshedAt = data.refreshed_at || null;
}

async function renderProviderTab(siteKey) {
  const provider = state.providers.find((p) => p.site_key === siteKey);
  if (!provider || state.activeTab !== `provider:${siteKey}`) return;

  // Retire the previous form immediately. A late response must never replace
  // a newer tab's inputs, even when the same provider is opened twice.
  const container = els.providerViewContainer;
  const loading = document.createElement("p");
  loading.textContent = `Loading ${provider.display_name}…`;
  container.replaceChildren(loading);

  let credsData;
  try {
    const credsResp = await fetch(`/api/providers/${encodeURIComponent(siteKey)}/credentials`);
    credsData = credsResp.ok ? await credsResp.json() : { auth_status: provider.auth_status, credentials: { fields: {} } };
    if (siteKey === "telegram") {
      await Promise.all([loadTelegramChannels(), loadTelegramDialogs()]);
    }
  } catch {
    loading.textContent = `Could not load ${provider.display_name}. Reopen the tab to retry.`;
    return;
  }
  if (!loading.isConnected || state.activeTab !== `provider:${siteKey}`) return;
  loading.remove();

  // Header
  const header = document.createElement("div");
  header.className = "panel-header-row";
  header.innerHTML = `
    <div>
      <h2>${escapeHtml(provider.icon || "🌐")} ${escapeHtml(provider.display_name)}</h2>
      <p class="subtitle">${escapeHtml(provider.description)}</p>
    </div>
  `;
  const hActions = document.createElement("div");
  hActions.className = "header-actions";
  const authBadge = document.createElement("span");
  const authValid = credsData.auth_status?.valid;
  authBadge.className = `badge ${authValid ? "ok" : "warn"}`;
  authBadge.textContent = credsData.auth_status?.summary || "Auth status";
  hActions.appendChild(authBadge);

  if (provider.provider_type === "custom") {
    const delBtn = document.createElement("button");
    delBtn.type = "button";
    delBtn.className = "btn btn-xs btn-danger";
    delBtn.textContent = "Delete Custom Tab";
    delBtn.addEventListener("click", async () => {
      if (!window.confirm(`Delete custom site tab "${provider.display_name}"?`)) return;
      const r = await fetch(`/api/providers/custom/${encodeURIComponent(siteKey)}`, { method: "DELETE" });
      if (r.ok) {
        showToast(`Deleted ${provider.display_name}`, "success");
        await loadProviders();
        switchTab("archive");
      }
    });
    hActions.appendChild(delBtn);
  }
  header.appendChild(hActions);
  container.appendChild(header);

  const grid = document.createElement("div");
  grid.className = "provider-grid";

  // Left Column: Job Runner & Parameters
  const jobCard = document.createElement("div");
  jobCard.className = "provider-card";
  let selectedMode = "standard";
  let selectedDest = provider.default_destination || "telegram";

  const toggleBar = document.createElement("div");
  toggleBar.className = "toggle-bar";

  let aiPromptWrap = null;
  if (provider.supports_ai_mode) {
    const modeWrap = document.createElement("div");
    const modeLabel = document.createElement("div");
    modeLabel.className = "chips-label field-label-row";
    modeLabel.style.padding = "0 0 4px";
    modeLabel.append(
      document.createTextNode("Extraction Mode "),
      createHelpTip(
        "Standard Mode uses the downloader built for this site. AI Scrape Mode lets your AI find photos and videos on unusual pages.",
        "Extraction Mode"
      )
    );
    modeWrap.appendChild(modeLabel);
    const seg = document.createElement("div");
    seg.className = "segmented";
    const btnStd = document.createElement("button");
    btnStd.type = "button";
    btnStd.className = "active";
    btnStd.textContent = "Standard Mode";
    const btnAi = document.createElement("button");
    btnAi.type = "button";
    btnAi.textContent = "✨ AI Scrape Mode";
    seg.append(btnStd, btnAi);
    modeWrap.appendChild(seg);
    toggleBar.appendChild(modeWrap);

    btnStd.addEventListener("click", () => {
      selectedMode = "standard";
      btnStd.classList.add("active");
      btnAi.classList.remove("active");
      if (aiPromptWrap) aiPromptWrap.hidden = true;
    });
    btnAi.addEventListener("click", () => {
      selectedMode = "ai";
      btnAi.classList.add("active");
      btnStd.classList.remove("active");
      if (aiPromptWrap) aiPromptWrap.hidden = false;
    });
  }

  const destWrap = document.createElement("div");
  const destLabel = document.createElement("div");
  destLabel.className = "chips-label field-label-row";
  destLabel.style.padding = "0 0 4px";
  destLabel.append(
    document.createTextNode("Output Destination "),
    createHelpTip(
      "Telegram zips files with your password, uploads them to your backup channel, and clears temp files. Local Only saves the .7z files on your server without uploading.",
      "Output Destination"
    )
  );
  destWrap.appendChild(destLabel);
  const destSeg = document.createElement("div");
  destSeg.className = "segmented";
  const btnTg = document.createElement("button");
  btnTg.type = "button";
  btnTg.className = selectedDest === "telegram" ? "active" : "";
  btnTg.textContent = "📦 Encrypted .7z → Telegram";
  const btnLocal = document.createElement("button");
  btnLocal.type = "button";
  btnLocal.className = selectedDest === "local" ? "active" : "";
  btnLocal.textContent = "💾 Local Only";
  btnTg.addEventListener("click", () => {
    selectedDest = "telegram";
    btnTg.classList.add("active");
    btnLocal.classList.remove("active");
  });
  btnLocal.addEventListener("click", () => {
    selectedDest = "local";
    btnLocal.classList.add("active");
    btnTg.classList.remove("active");
  });
  destSeg.append(btnTg, btnLocal);
  destWrap.appendChild(destSeg);
  toggleBar.appendChild(destWrap);
  jobCard.appendChild(toggleBar);

  if (provider.supports_ai_mode) {
    aiPromptWrap = document.createElement("div");
    aiPromptWrap.className = "params-grid full-span";
    aiPromptWrap.style.marginBottom = "10px";
    aiPromptWrap.hidden = true;
    aiPromptWrap.innerHTML = `
      <div class="field full-span">
        <div class="field-label-row">
          <label for="param-ai_prompt"><span>AI Scrape Prompt</span></label>
          <button type="button" class="help-tip" aria-label="Help: AI Scrape Prompt" data-help="Optional note telling the AI what to grab or skip (for example: 'download full-res photos only').">?</button>
        </div>
        <textarea id="param-ai_prompt" placeholder="Find all high-resolution images and videos on this page..."></textarea>
      </div>
      <div class="field">
        <div class="field-label-row">
          <label for="param-ai_fetch_strategy"><span>Fetch Strategy</span></label>
          <button type="button" class="help-tip" aria-label="Help: Fetch Strategy" data-help="Auto tries the fast method first and switches to a full browser automatically if a site needs it. Leave on Auto unless a site fails to load.">?</button>
        </div>
        <select id="param-ai_fetch_strategy">
          <option value="auto">Auto (Fast → Full Browser)</option>
          <option value="httpx">Fast Mode Only</option>
          <option value="playwright">Full Browser (JS-Heavy Sites)</option>
        </select>
      </div>
      <div class="field field-checkbox">
        <input type="checkbox" id="param-ai_force" />
        <label for="param-ai_force" class="field-label-row" style="cursor:pointer;"><span>Force fresh AI parse</span></label>
        <button type="button" class="help-tip" aria-label="Help: Force fresh AI parse" data-help="Makes the AI re-read the page from scratch instead of reusing a saved shortcut (uses AI credits).">?</button>
      </div>
    `;
    jobCard.appendChild(aiPromptWrap);
  }

  let tgSelectedBanner = null;
  if (siteKey === "telegram") {
    tgSelectedBanner = document.createElement("div");
    tgSelectedBanner.className = "selected-channel-banner unset";
    tgSelectedBanner.id = "tgSelectedBanner";
    jobCard.appendChild(tgSelectedBanner);
  }

  const paramsForm = document.createElement("form");
  const paramsGrid = document.createElement("div");
  paramsGrid.className = "params-grid";
  const advancedGrid = document.createElement("div");
  advancedGrid.className = "params-grid";
  const paramInputs = {};
  let hasAdvanced = false;

  const buildFieldElement = (field) => {
    const wrap = document.createElement("div");
    wrap.className = "field";
    const fieldDomId = `param-${siteKey}-${field.key}`;
    if (field.type === "textarea" || field.key === "targets" || field.key === "urls") {
      wrap.classList.add("full-span");
    }
    if (field.type === "boolean") {
      wrap.classList.add("field-checkbox");
      const inp = document.createElement("input");
      inp.type = "checkbox";
      inp.id = fieldDomId;
      inp.checked = Boolean(field.default);
      const lbl = document.createElement("label");
      lbl.htmlFor = fieldDomId;
      lbl.style.cursor = "pointer";
      const lblSpan = document.createElement("span");
      lblSpan.textContent = field.label;
      lbl.appendChild(lblSpan);
      wrap.append(inp, lbl);
      if (field.help) wrap.appendChild(createHelpTip(field.help, field.label));
      paramInputs[field.key] = { type: field.type, el: inp };
    } else {
      const labelRow = document.createElement("div");
      labelRow.className = "field-label-row";
      const lbl = document.createElement("label");
      lbl.htmlFor = fieldDomId;
      const lblSpan = document.createElement("span");
      lblSpan.textContent = field.label + (field.required ? " *" : "");
      lbl.appendChild(lblSpan);
      labelRow.appendChild(lbl);
      if (field.help) labelRow.appendChild(createHelpTip(field.help, field.label));
      wrap.appendChild(labelRow);

      let inp;
      if (field.type === "textarea") {
        inp = document.createElement("textarea");
        inp.value = field.default || "";
      } else if (field.type === "select") {
        inp = document.createElement("select");
        for (const opt of field.options || []) {
          const o = document.createElement("option");
          o.value = opt.value;
          o.textContent = opt.label;
          if (String(field.default) === String(opt.value)) o.selected = true;
          inp.appendChild(o);
        }
      } else {
        inp = document.createElement("input");
        inp.type = field.type === "number" ? "number" : field.type === "date" ? "date" : "text";
        if (field.type === "number") inp.step = "any";
        inp.value = field.default !== undefined && field.default !== null ? String(field.default) : "";
      }
      inp.id = fieldDomId;
      if (field.placeholder) inp.placeholder = field.placeholder;
      wrap.appendChild(inp);
      paramInputs[field.key] = { type: field.type, el: inp };
    }
    return wrap;
  };

  for (const field of provider.params || []) {
    const el = buildFieldElement(field);
    if (field.advanced) {
      hasAdvanced = true;
      advancedGrid.appendChild(el);
    } else {
      paramsGrid.appendChild(el);
    }
  }
  paramsForm.appendChild(paramsGrid);

  if (hasAdvanced) {
    const advDrawer = document.createElement("details");
    advDrawer.className = "advanced-drawer";
    const advSummary = document.createElement("summary");
    advSummary.textContent = `⚙ Advanced Options (${advancedGrid.children.length})`;
    advDrawer.append(advSummary, advancedGrid);
    paramsForm.appendChild(advDrawer);
  }

  const collectFormParams = () => {
    const collected = {};
    for (const [k, meta] of Object.entries(paramInputs)) {
      if (meta.el.disabled) continue;
      if (meta.type === "boolean") {
        collected[k] = meta.el.checked;
      } else if (meta.type === "number") {
        collected[k] = meta.el.value === "" ? null : Number(meta.el.value);
      } else {
        collected[k] = meta.el.value;
      }
    }
    if (selectedMode === "ai" && aiPromptWrap) {
      collected.ai_prompt = aiPromptWrap.querySelector("#param-ai_prompt")?.value || "";
      collected.fetch_strategy = aiPromptWrap.querySelector("#param-ai_fetch_strategy")?.value || "auto";
      collected.force_ai = Boolean(aiPromptWrap.querySelector("#param-ai_force")?.checked);
    }
    return collected;
  };

  const submitProviderJob = async () => {
    const collected = collectFormParams();
    if (siteKey === "telegram" && collected.channel_id) {
      const cidNum = Number(collected.channel_id);
      const dlg = state.tgDialogs.find((d) => Number(d.channel_id) === cidNum);
      const ch = state.tgChannels.find((c) => Number(c.channel_id) === cidNum);
      const chTitle = (dlg?.title || ch?.title || "").trim();
      const chUname = (dlg?.username || ch?.username || "").trim().replace(/^@/, "");
      if (chTitle) collected.channel_title = chTitle;
      if (chUname) collected.channel_username = chUname;
    }
    runBtn.disabled = true;
    try {
      const resp = await fetch("/api/jobs", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          site_key: siteKey,
          mode: selectedMode,
          destination: selectedDest,
          params: collected,
        }),
      });
      const data = await resp.json();
      if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
      showToast(`Queued Job #${data.job.id} (${provider.display_name})`, "success");
      await loadJobs();
      switchTab("jobs");
    } catch (err) {
      showToast(`Could not queue job: ${err.message}`, "error");
    } finally {
      runBtn.disabled = false;
    }
  };

  const runActions = document.createElement("div");
  runActions.className = "header-actions";
  runActions.style.marginTop = "14px";
  const runBtn = document.createElement("button");
  runBtn.type = "submit";
  runBtn.className = "btn btn-primary";
  runBtn.textContent = provider.submit_label || `▶ Start ${provider.display_name} Job`;
  runActions.appendChild(runBtn);
  paramsForm.appendChild(runActions);

  paramsForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    await submitProviderJob();
  });
  jobCard.appendChild(paramsForm);

  const updateSelectedBanner = () => {
    if (!tgSelectedBanner || !paramInputs.channel_id) return;
    const rawId = String(paramInputs.channel_id.el.value || "").trim();
    const numId = rawId ? Number(rawId) : null;
    state.tgSelectedChannelId = numId;
    if (!numId) {
      tgSelectedBanner.className = "selected-channel-banner unset";
      tgSelectedBanner.innerHTML = `
        <div>
          <strong>No Telegram Channel Selected</strong>
          <div class="subtitle">Pick a channel by name on the right (or enter an ID below).</div>
        </div>
      `;
      return;
    }
    const dlg = state.tgDialogs.find((d) => Number(d.channel_id) === numId);
    const ch = state.tgChannels.find((c) => Number(c.channel_id) === numId);
    const title = dlg?.title || ch?.title || `Channel ${numId}`;
    const uname = dlg?.username ? `@${dlg.username}` : "";
    const roleText = ch?.role ? ` · Registered ${ch.role} (Last #${ch.last_msg_id})` : "";
    const prof = ch?.ai_profile && ch.ai_profile.channel_pattern ? ch.ai_profile : dlg?.ai_profile && dlg.ai_profile.channel_pattern ? dlg.ai_profile : null;
    tgSelectedBanner.className = "selected-channel-banner";
    tgSelectedBanner.innerHTML = `
      <div>
        <div class="channel-picker-title">
          <span>📣 Selected: ${escapeHtml(title)}</span>
          ${prof ? `<span class="badge strategy">🧠 ${escapeHtml(formatStrategyLabel(prof.channel_pattern))}</span>` : ""}
        </div>
        <div class="subtitle"><code>${numId}</code> ${escapeHtml(uname)}${escapeHtml(roleText)}</div>
        ${prof?.summary ? `<div class="channel-strategy-summary">${escapeHtml(prof.summary)}</div>` : ""}
      </div>
    `;
    const analyzeBtn = document.createElement("button");
    analyzeBtn.type = "button";
    analyzeBtn.className = "btn btn-xs btn-secondary";
    analyzeBtn.textContent = prof ? "🔄 Re-analyze Channel" : "🧠 Analyze Channel";
    analyzeBtn.addEventListener("click", async () => {
      analyzeBtn.disabled = true;
      const ok = await analyzeTelegramChannelRequest(numId, title);
      analyzeBtn.disabled = false;
      if (ok && state.activeTab === "provider:telegram") {
        renderProviderTab("telegram");
      }
    });
    tgSelectedBanner.appendChild(analyzeBtn);
  };

  if (siteKey === "telegram") {
    if (paramInputs.channel_id) {
      paramInputs.channel_id.el.addEventListener("input", updateSelectedBanner);
      if (state.tgSelectedChannelId && !paramInputs.channel_id.el.value) {
        paramInputs.channel_id.el.value = String(state.tgSelectedChannelId);
      }
    }
    updateSelectedBanner();
  }

  const rightCol = document.createElement("div");
  if (siteKey === "telegram") {
    rightCol.appendChild(telegramSetupCard(authBadge));
  } else {
    const authCard = document.createElement("div");
    authCard.className = "provider-card";
    const authTitle = document.createElement("h3");
    authTitle.className = "heading-with-help";
    authTitle.style.margin = "0 0 8px";
    authTitle.append(
      document.createTextNode("🔐 Authentication & Session "),
      createHelpTip(
        provider.auth.cookies_help || "Your logins and cookies are stored encrypted on your server.",
        "Login & Cookies"
      )
    );
    authCard.appendChild(authTitle);

    if (provider.auth.cookies_primary) {
      const pNote = document.createElement("div");
      pNote.className = "badge warn";
      pNote.style.marginBottom = "10px";
      pNote.style.whiteSpace = "normal";
      pNote.textContent = provider.auth.cookies_help;
      authCard.appendChild(pNote);
    }

    let cookiesArea = null;
    if (provider.auth.supports_cookies) {
      const cField = document.createElement("div");
      cField.className = "field";
      cField.style.marginBottom = "10px";
      const cHead = document.createElement("div");
      cHead.style.display = "flex";
      cHead.style.justifyContent = "space-between";
      cHead.style.alignItems = "center";
      cHead.style.gap = "8px";
      cHead.style.flexWrap = "wrap";
      const cLabel = document.createElement("span");
      cLabel.className = "field-label-row";
      cLabel.append(
        document.createTextNode("Cookies (Netscape cookies.txt or JSON) "),
        createHelpTip(
          "Paste or upload cookies exported from your browser so this site tab can open logged-in pages or pass checks.",
          "Browser Cookies"
        )
      );
      cHead.appendChild(cLabel);
      const fileInp = document.createElement("input");
      fileInp.type = "file";
      fileInp.accept = ".txt,.json";
      fileInp.style.fontSize = "0.75rem";
      fileInp.addEventListener("change", async (e) => {
        const file = e.target.files?.[0];
        if (!file) return;
        cookiesArea.value = await file.text();
        showToast(`Loaded ${file.name} into cookies field (click Save Auth to store encrypted).`, "info");
      });
      cHead.appendChild(fileInp);
      cField.appendChild(cHead);

      cookiesArea = document.createElement("textarea");
      cookiesArea.placeholder = credsData.credentials?.has_cookies
        ? "Cookies are saved encrypted on your server. Paste new cookies here if you want to replace them..."
        : "# Netscape HTTP Cookie File\n.x.com\tTRUE\t/\tTRUE\t...";
      cField.appendChild(cookiesArea);

      const meta = credsData.auth_status?.cookie_meta || {};
      if (meta.count) {
        const metaLine = document.createElement("small");
        metaLine.className = "field-help";
        metaLine.textContent = `Stored: ${meta.valid_count}/${meta.count} valid (${meta.format}) · Domains: ${(meta.domains || []).join(", ")}`;
        cField.appendChild(metaLine);
      }
      authCard.appendChild(cField);
    }

    const loginInputs = {};
    for (const lf of provider.auth.login_fields || []) {
      const lWrap = document.createElement("div");
      lWrap.className = "field";
      lWrap.style.marginBottom = "8px";
      const lId = `auth-${siteKey}-${lf.key}`;
      const lRow = document.createElement("div");
      lRow.className = "field-label-row";
      const lbl = document.createElement("label");
      lbl.htmlFor = lId;
      const lblSpan = document.createElement("span");
      lblSpan.textContent = lf.label;
      lbl.appendChild(lblSpan);
      lRow.appendChild(lbl);
      if (lf.help) lRow.appendChild(createHelpTip(lf.help, lf.label));
      lWrap.appendChild(lRow);

      let inp;
      if (lf.type === "textarea") {
        inp = document.createElement("textarea");
      } else {
        inp = document.createElement("input");
        inp.type = lf.type === "password" ? "password" : "text";
      }
      inp.id = lId;
      inp.value = credsData.credentials?.fields?.[lf.key] || "";
      if (lf.placeholder) inp.placeholder = lf.placeholder;
      lWrap.appendChild(inp);
      loginInputs[lf.key] = inp;
      authCard.appendChild(lWrap);
    }

    if (provider.auth.supports_cookies || (provider.auth.login_fields || []).length) {
      const authBtns = document.createElement("div");
      authBtns.className = "header-actions";
      authBtns.style.marginTop = "10px";

      const saveAuthBtn = document.createElement("button");
      saveAuthBtn.type = "button";
      saveAuthBtn.className = "btn btn-primary";
      saveAuthBtn.textContent = "💾 Save Encrypted Auth";
      saveAuthBtn.addEventListener("click", async () => {
        const credsPayload = {};
        for (const [k, el] of Object.entries(loginInputs)) {
          credsPayload[k] = el.value;
        }
        const body = { credentials: credsPayload };
        if (cookiesArea && cookiesArea.value.trim()) {
          body.cookies_raw = cookiesArea.value;
        }
        const r = await fetch(`/api/providers/${encodeURIComponent(siteKey)}/credentials`, {
          method: "PUT",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        });
        const res = await r.json();
        if (!r.ok) {
          showToast(res.detail || "Failed to save auth", "error");
          return;
        }
        showToast(`Saved encrypted auth: ${res.auth_status?.summary}`, "success");
        await loadProviders();
        renderProviderTab(siteKey);
      });
      authBtns.appendChild(saveAuthBtn);

      if (provider.auth.supports_test_login) {
        const testBtn = document.createElement("button");
        testBtn.type = "button";
        testBtn.className = "btn btn-secondary";
        testBtn.textContent = "🧪 Test Login / Session";
        testBtn.addEventListener("click", async () => {
          testBtn.disabled = true;
          try {
            const r = await fetch(`/api/providers/${encodeURIComponent(siteKey)}/test-auth`, { method: "POST" });
            const res = await r.json();
            showToast(res.message || "Checked", res.ok ? "success" : "error");
          } finally {
            testBtn.disabled = false;
          }
        });
        authBtns.appendChild(testBtn);
      }
      authCard.appendChild(authBtns);
    } else {
      const note = document.createElement("p");
      note.className = "subtitle";
      note.textContent = provider.auth.cookies_help;
      authCard.appendChild(note);
    }

    rightCol.appendChild(authCard);
  }

  if (siteKey === "telegram") {
    const channelPicker = buildTelegramChannelsCard(paramInputs, updateSelectedBanner, submitProviderJob);
    rightCol.appendChild(channelPicker);
    if (paramInputs.links && paramInputs.include_album) {
      const hint = document.createElement("p");
      hint.className = "subtitle full-span";
      hint.textContent = "One t.me link per line. Use ?single for just one message. Archived files are skipped. Channel sync positions stay unchanged.";
      const links = paramInputs.links.el;
      links.rows = 5;
      links.spellcheck = false;
      links.closest(".field").appendChild(hint);
      const updateOperation = () => {
        const byLink = paramInputs.action.el.value === "download_links";
        for (const [key, { el }] of Object.entries(paramInputs)) {
          if (key === "action" || key === "concurrent_downloads") continue;
          const linkField = key === "links" || key === "include_album";
          el.disabled = linkField !== byLink;
          el.closest(".field").hidden = el.disabled;
        }
        links.required = byLink;
        tgSelectedBanner.hidden = channelPicker.hidden = byLink;
        const summary = paramsForm.querySelector(".advanced-drawer summary");
        if (summary) summary.textContent = `⚙ Advanced Options (${advancedGrid.querySelectorAll(".field:not([hidden])").length})`;
        runBtn.textContent = byLink ? "Queue Telegram Post Links" : provider.submit_label || `▶ Start ${provider.display_name} Job`;
      };
      paramInputs.action.el.addEventListener("change", updateOperation);
      updateOperation();
    }
  }

  grid.append(jobCard, rightCol);
  container.appendChild(grid);
}

function formatStrategyLabel(pat) {
  const map = {
    direct_media: "Direct Media",
    catalog_with_comments: "Catalog + Comments",
    discussion_group: "Discussion Threads",
    link_catalog: "External Links",
  };
  return map[pat] || pat || "Not analyzed";
}

async function analyzeTelegramChannelRequest(channelId, title) {
  try {
    const resp = await fetch(`/api/telegram/channels/${encodeURIComponent(channelId)}/analyze`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ use_ai: true }),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    await loadTelegramChannels();
    await loadTelegramDialogs(false);
    const pat = data.profile?.channel_pattern;
    showToast(`Analyzed ${title || channelId}: ${formatStrategyLabel(pat)}`, "success");
    return true;
  } catch (err) {
    showToast(`Channel analysis failed: ${err.message}`, "error");
    return false;
  }
}

function telegramSetupCard(badge) {
  const card = document.createElement("details");
  card.className = "provider-card";
  card.innerHTML = '<summary>Connect Telegram</summary>' +
    '<p class="subtitle">Create an application at <a href="https://my.telegram.org/apps" target="_blank" rel="noopener noreferrer">my.telegram.org</a>. Leave both API fields empty to reuse saved credentials.</p>' +
    '<form autocomplete="off"><div class="setup-fields"></div>' +
    '<button class="btn btn-primary" type="submit">Send code</button> ' +
    '<button class="btn" type="button" hidden>Start over</button>' +
    '<p role="status" class="subtitle"></p></form>';
  const form = card.querySelector("form");
  const check = document.createElement("button");
  check.className = "btn btn-secondary";
  check.type = "button";
  check.textContent = "Check existing session";
  form.before(check);
  const fields = form.querySelector(".setup-fields");
  const [submit, reset] = form.querySelectorAll("button");
  const status = form.querySelector('[role="status"]');
  const steps = {
    send: ["Send code", "Enter your phone number with country code.",
      ["api_id", "API ID", "number"], ["api_hash", "API hash", "password"], ["phone", "Phone (+country code)", "tel"]],
    code: ["Verify code", "Check Telegram for your sign-in code.", ["code", "Login code", "text"]],
    password: ["Sign in", "Two-step verification is enabled.", ["password", "Telegram password", "password"]],
    connected: ["", "Connected. Use Refresh from Telegram below to choose a channel."]
  };
  let action;
  function render(step) {
    action = step;
    const [caption, hint, ...inputs] = steps[step];
    status.textContent = hint;
    submit.hidden = step === "connected";
    check.hidden = step !== "send";
    if (step === "connected") {
      badge.textContent = "Connected";
      badge.className = "badge ok";
    }
    reset.hidden = step === "send" || submit.hidden;
    submit.textContent = caption;
    fields.replaceChildren();
    for (const [name, label, type] of inputs) {
      const row = document.createElement("label");
      row.className = "field";
      const input = document.createElement("input");
      Object.assign(input, { name, type, required: !name.startsWith("api_"), autocomplete: "off" });
      row.append(label, input);
      fields.append(row);
    }
  }
  check.onclick = async () => {
    check.disabled = submit.disabled = true;
    status.textContent = "Checking session…";
    try {
      const response = await fetch("/api/providers/telegram/test-auth", {method: "POST"});
      const result = await response.json();
      if (result.ok) render("connected");
      else status.textContent = result.message || "Sign in below to connect Telegram.";
    } catch {
      status.textContent = "Session check failed. Try again.";
    } finally {
      check.disabled = submit.disabled = false;
    }
  };
  reset.onclick = () => render("send");
  form.onsubmit = async event => {
    event.preventDefault();
    const body = JSON.stringify({action, ...Object.fromEntries(new FormData(form))});
    check.disabled = submit.disabled = reset.disabled = true;
    status.textContent = "Contacting Telegram…";
    try {
      const response = await fetch("/api/telegram/sign-in", {
        method: "POST", headers: {"Content-Type": "application/json", "X-Studio-Setup": "1"}, body
      });
      const result = await response.json();
      if (response.ok) render(result.step);
      else {
        if (response.status === 409) render("send");
        status.textContent = result.detail;
      }
    } catch {
      status.textContent = "Connection interrupted. Try again.";
    } finally {
      check.disabled = submit.disabled = reset.disabled = false;
    }
  };
  render("send");
  return card;
}

function buildTelegramChannelsCard(paramInputs, updateSelectedBanner, submitProviderJob) {
  const card = document.createElement("div");
  card.className = "provider-card";

  const hdr = document.createElement("div");
  hdr.className = "panel-header-row";
  const hLeft = document.createElement("div");
  const hTitle = document.createElement("h3");
  hTitle.className = "heading-with-help";
  hTitle.style.margin = "0";
  hTitle.append(
    document.createTextNode("📡 Telegram Channels & Groups "),
    createHelpTip(
      "Shows your Telegram channels and groups by name. Click Refresh from Telegram if a channel is missing or was renamed.",
      "Pick a Channel by Name"
    )
  );
  const statusLine = document.createElement("p");
  statusLine.className = "subtitle";
  hLeft.append(hTitle, statusLine);

  const refreshBtn = document.createElement("button");
  refreshBtn.type = "button";
  refreshBtn.id = "tgRefreshDialogsBtn";
  refreshBtn.className = "btn btn-xs btn-secondary";
  refreshBtn.textContent = "↻ Refresh from Telegram";
  hdr.append(hLeft, refreshBtn);
  card.appendChild(hdr);

  const tools = document.createElement("div");
  tools.className = "tg-panel-tools";
  tools.innerHTML = `
    <button type="button" class="btn btn-xs btn-secondary" id="tgCheckDcs">Check all DCs</button>
    <button type="button" class="btn btn-xs btn-secondary" id="tgCache">Cancelled job cache</button>
    <span class="subtitle">Recent media locations · Cross-DC transfers may be slower. Speed varies.</span>`;
  const cacheList = document.createElement("div");
  cacheList.hidden = true;
  card.append(tools, cacheList);
  const checkBtn = tools.querySelector("#tgCheckDcs");
  const cacheBtn = tools.querySelector("#tgCache");
  checkBtn.addEventListener("click", async () => {
    const ids = mergedChannelItems().map(d => d.channel_id);
    if (!ids.length) return showToast("Refresh from Telegram first.", "info");
    checkBtn.disabled = refreshBtn.disabled = true;
    let missing = 0;
    try {
      for (let i = 0; i < ids.length && card.isConnected; i += 10) {
        checkBtn.textContent = `Checking DCs · ${i}/${ids.length}`;
        const r = await fetch("/api/telegram/media-dcs", {
          method: "POST", headers: {"Content-Type": "application/json"},
          body: JSON.stringify(ids.slice(i, i + 10)),
        });
        const data = await r.json();
        if (!r.ok) throw new Error(data.detail);
        state.tgDc = data.dc;
        missing += data.unavailable;
        renderDialogCards();
      }
      if (card.isConnected) showToast(missing
        ? `No recent media found for ${missing} channels. Kept any earlier observations.`
        : "Media DCs updated.", "info");
    } catch (err) {
      showToast(err.message, "error");
    } finally {
      checkBtn.disabled = refreshBtn.disabled = false;
      checkBtn.textContent = "Check all DCs";
    }
  });

  cacheBtn.addEventListener("click", async () => {
    if (!cacheList.hidden) {
      cacheList.hidden = true;
      cacheBtn.textContent = "Cancelled job cache";
      return;
    }
    cacheBtn.disabled = true;
    try {
      const r = await fetch("/api/telegram/cancelled-cache", {cache: "no-store"});
      if (!r.ok) throw new Error("Could not inspect temporary files. Try again shortly.");
      const jobs = await r.json();
      cacheList.replaceChildren();
      if (!jobs.length) return showToast("No cached files left for cancelled Telegram jobs.", "info");
      cacheList.hidden = false;
      cacheBtn.textContent = "Hide cancelled job cache";
      for (const job of jobs) {
        const row = document.createElement("div");
        row.className = "tg-panel-tools";
        const name = document.createElement("span");
        name.textContent = `#${job.id} · ${job.name} · ${formatBytes(job.bytes)}`;
        const clear = document.createElement("button");
        clear.type = "button";
        clear.className = "btn btn-xs btn-danger";
        clear.textContent = "Clear cache";
        clear.onclick = async () => {
          if (!confirm(`Clear temporary files and multipart recovery for cancelled job #${job.id}? Retry may download the unfinished batch again and resend parts already sent to Telegram. Archived batches and channel progress stay intact.`)) return;
          clear.disabled = true;
          try {
            const result = await fetch(`/api/telegram/cancelled-cache/${job.id}`, {method: "DELETE"});
            if (!result.ok) throw new Error((await result.json()).detail);
            row.remove();
            if (!cacheList.childElementCount) cacheBtn.click();
            showToast(`Cleared cache for job #${job.id}.`, "success");
          } catch (err) {
            showToast(err.message, "error");
            clear.disabled = false;
          }
        };
        row.append(name, clear);
        cacheList.append(row);
      }
    } catch (err) {
      showToast(err.message, "error");
    } finally {
      cacheBtn.disabled = false;
    }
  });

  const searchWrap = document.createElement("div");
  searchWrap.className = "search-input-wrap";
  searchWrap.style.marginBottom = "8px";
  searchWrap.innerHTML = `<span class="search-icon">🔎</span>`;
  const searchInp = document.createElement("input");
  searchInp.type = "search";
  searchInp.id = "tgDialogSearchInput";
  searchInp.placeholder = "Filter by name, @username, ID, DC or route...";
  searchInp.value = state.tgDialogSearch || "";
  searchWrap.appendChild(searchInp);
  card.appendChild(searchWrap);

  const listEl = document.createElement("div");
  listEl.className = "channel-picker-list";
  card.appendChild(listEl);

  const applyChannelSelection = (item) => {
    if (paramInputs.channel_id) {
      paramInputs.channel_id.el.value = String(item.channel_id);
    }
    const ch = state.tgChannels.find((c) => Number(c.channel_id) === Number(item.channel_id));
    if (ch) {
      if (paramInputs.caption_at_end) paramInputs.caption_at_end.el.checked = Boolean(ch.caption_at_end);
      if (paramInputs.fetch_comments) paramInputs.fetch_comments.el.checked = Boolean(ch.fetch_comments);
      if (paramInputs.smart_ai_assist && ch.smart_ai_assist !== undefined) {
        paramInputs.smart_ai_assist.el.checked = Boolean(ch.smart_ai_assist);
      }
      if (paramInputs.skip_promo_chatter && ch.skip_promo_chatter !== undefined) {
        paramInputs.skip_promo_chatter.el.checked = Boolean(ch.skip_promo_chatter);
      }
      if (paramInputs.concurrent_downloads && ch.concurrent_downloads) {
        paramInputs.concurrent_downloads.el.value = String(ch.concurrent_downloads);
      }
    }
    if (paramInputs.catalog_channel_id) {
      paramInputs.catalog_channel_id.el.value =
        ch && ch.catalog_channel_id ? String(ch.catalog_channel_id) : "";
    }
    updateSelectedBanner();
    renderDialogCards();
  };

  const mergedChannelItems = () => {
    const byId = new Map();
    for (const d of state.tgDialogs) {
      byId.set(Number(d.channel_id), { ...d });
    }
    for (const ch of state.tgChannels) {
      const existing = byId.get(Number(ch.channel_id));
      if (existing) {
        existing.registered_role = ch.role;
        existing.registered_last_msg_id = ch.last_msg_id;
        existing.caption_at_end = ch.caption_at_end;
        existing.fetch_comments = ch.fetch_comments;
        existing.concurrent_downloads = ch.concurrent_downloads;
        existing.catalog_channel_id = ch.catalog_channel_id;
        existing.smart_ai_assist = ch.smart_ai_assist;
        existing.skip_promo_chatter = ch.skip_promo_chatter;
        existing.ai_profile = ch.ai_profile;
        existing.rule_profile = ch.rule_profile;
        existing.archived_bytes = ch.archived_bytes || 0;
        existing.archived_batches = ch.archived_batches || 0;
        existing.archived_grouped_sets = ch.archived_grouped_sets || 0;
        existing.archived_rows = ch.archived_rows || 0;
        if (!existing.title && ch.title) existing.title = ch.title;
      } else {
        byId.set(Number(ch.channel_id), {
          channel_id: Number(ch.channel_id),
          title: ch.title || `Channel ${ch.channel_id}`,
          username: ch.username || "",
          entity_type: "channel",
          participants_count: null,
          registered_role: ch.role,
          registered_last_msg_id: ch.last_msg_id,
          smart_ai_assist: ch.smart_ai_assist,
          skip_promo_chatter: ch.skip_promo_chatter,
          ai_profile: ch.ai_profile,
          rule_profile: ch.rule_profile,
          archived_bytes: ch.archived_bytes || 0,
          archived_batches: ch.archived_batches || 0,
          archived_grouped_sets: ch.archived_grouped_sets || 0,
          archived_rows: ch.archived_rows || 0,
        });
      }
    }
    return Array.from(byId.values());
  };

  const renderDialogCards = () => {
    const home = state.tgDc.home;
    const allItems = mergedChannelItems().map(item => {
      const sample = state.tgDc.channels?.[item.channel_id];
      const ids = sample?.ids || [];
      const route = !home || !ids.length ? "" : !ids.includes(home) ? "Cross-DC" : ids.length > 1 ? "Mixed" : "Home";
      const label = ids.length ? ids.map(id => "DC " + id).join(" / ") : "DC unknown";
      const hint = sample ? `Observed in ${sample.source} · ${sample.updated.slice(0, 16).replace("T", " ")} UTC`
        : "Use Check all DCs to sample the last 20 posts. Text-only posts have no media DC.";
      return {...item, route, label, hint};
    });
    const q = (state.tgDialogSearch || "").trim().toLowerCase();
    const filtered = q
      ? allItems.filter(
          (d) =>
            (d.title || "").toLowerCase().includes(q) ||
            (d.username || "").toLowerCase().includes(q) ||
            String(d.channel_id).includes(q) ||
            (d.label + " " + d.route).toLowerCase().includes(q) ||
            (d.registered_role || "").toLowerCase().includes(q)
        )
      : allItems;

    const refreshText = state.tgDialogsRefreshedAt
      ? `Synced ${state.tgDialogsRefreshedAt.slice(0, 19).replace("T", " ")} UTC`
      : "Not synced from Telegram yet";
    statusLine.textContent = `${filtered.length} / ${allItems.length} channels · Home DC ${home || "unknown"} · ${refreshText}`;

    listEl.innerHTML = "";
    if (!filtered.length) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.style.padding = "22px 14px";
      empty.textContent = state.tgDialogs.length
        ? "No matching channels found for this filter."
        : 'Click "Refresh from Telegram" to discover your joined channels and groups by name.';
      listEl.appendChild(empty);
      return;
    }

    for (const item of filtered) {
      const row = document.createElement("div");
      const isBackup = item.registered_role === "backup";
      const isSelected = Number(state.tgSelectedChannelId) === Number(item.channel_id);
      row.className = `channel-picker-card ${isSelected ? "selected" : ""}`;
      row.addEventListener("click", () => {
        if (isBackup) {
          showToast("Backup destination channel — uploads go here automatically.", "info");
          return;
        }
        applyChannelSelection(item);
        showToast(`Selected ${item.title || item.channel_id}`, "info");
      });

      const info = document.createElement("div");
      info.className = "channel-picker-info";
      const regBadge = item.registered_role
        ? `<span class="badge ${isBackup ? "warn" : "ok"}">${escapeHtml(item.registered_role)}${item.registered_last_msg_id ? ` · #${item.registered_last_msg_id}` : ""}</span>`
        : "";
      const prof = item.ai_profile && item.ai_profile.channel_pattern ? item.ai_profile : null;
      const rules = item.rule_profile && typeof item.rule_profile === "object" ? item.rule_profile : null;
      const rulesOn = Boolean(rules && rules.enabled);
      const profBadge = prof
        ? `<span class="badge strategy" title="${escapeHtml(prof.summary || "")}">🧠 ${escapeHtml(prof.channel_pattern)}</span>`
        : "";
      const ruleBadge = rulesOn
        ? `<span class="badge ok" title="${escapeHtml(rules.summary || "Custom local parsing rules enabled")}">📜 Rules On</span>`
        : "";
      info.innerHTML = `
        <div class="channel-picker-title">
          <span>${escapeHtml(item.title || `Channel ${item.channel_id}`)}</span>
          <span class="badge">${escapeHtml(item.entity_type || "channel")}</span>
          <span class="badge ${item.route === "Home" ? "ok" : item.route ? "warn" : ""}" title="${escapeHtml(item.hint)}">${escapeHtml(item.label)}${item.route ? " · " + item.route : ""}</span>
          ${regBadge}
          ${ruleBadge}
          ${profBadge}
          ${item.archived_bytes ? `<span class="badge batch">${escapeHtml(formatBytes(item.archived_bytes))}</span>` : ""}
        </div>
        <div class="channel-picker-meta">
          <code>${item.channel_id}</code>
          ${item.username ? `<span>@${escapeHtml(item.username)}</span>` : ""}
          ${item.participants_count ? `<span>${Number(item.participants_count).toLocaleString()} members</span>` : ""}
          ${(item.archived_batches || item.archived_grouped_sets) ? `<span>${item.archived_batches || 0} batches · ${item.archived_grouped_sets || item.archived_rows || 0} sets</span>` : ""}
        </div>
        ${prof?.summary ? `<div class="channel-strategy-summary">${escapeHtml(prof.summary)}</div>` : ""}
      `;

      const acts = document.createElement("div");
      acts.className = "channel-picker-actions";

      if (isBackup) {
        const backupNote = document.createElement("span");
        backupNote.className = "badge warn";
        backupNote.textContent = "🔒 Backup destination";
        acts.appendChild(backupNote);
      } else {
        const selBtn = document.createElement("button");
        selBtn.type = "button";
        selBtn.className = "btn btn-xs";
        selBtn.textContent = isSelected ? "Selected ✓" : "Select";
        selBtn.addEventListener("click", (e) => {
          e.stopPropagation();
          applyChannelSelection(item);
          showToast(`Selected ${item.title || item.channel_id}`, "info");
        });

        const dlBtn = document.createElement("button");
        dlBtn.type = "button";
        dlBtn.className = "btn btn-xs btn-primary";
        dlBtn.textContent = "⬇ Download Now";
        dlBtn.addEventListener("click", async (e) => {
          e.stopPropagation();
          applyChannelSelection(item);
          await submitProviderJob();
        });

        const saveSrcBtn = document.createElement("button");
        saveSrcBtn.type = "button";
        saveSrcBtn.className = "btn btn-xs btn-secondary";
        saveSrcBtn.textContent = item.registered_role === "source" ? "★ Source" : "☆ Save Source";
        saveSrcBtn.addEventListener("click", async (e) => {
          e.stopPropagation();
          const r = await fetch("/api/telegram/channels", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              channel_id: Number(item.channel_id),
              title: item.title || "",
              role: "source",
            }),
          });
          if (r.ok) {
            showToast(`Saved ${item.title || item.channel_id} as source channel`, "success");
            await loadTelegramChannels();
            updateSelectedBanner();
            renderDialogCards();
          }
        });

        const setCatBtn = document.createElement("button");
        setCatBtn.type = "button";
        setCatBtn.className = "btn btn-xs";
        setCatBtn.textContent = "📚 Set Catalog";
        setCatBtn.addEventListener("click", async (e) => {
          e.stopPropagation();
          if (paramInputs.catalog_channel_id) {
            paramInputs.catalog_channel_id.el.value = String(item.channel_id);
          }
          await fetch("/api/telegram/channels", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              channel_id: Number(item.channel_id),
              title: item.title || "",
              role: "catalog",
            }),
          });
          showToast(`Set ${item.title || item.channel_id} as Catalog Channel`, "success");
          await loadTelegramChannels();
          renderDialogCards();
        });

        const analyzeBtn = document.createElement("button");
        analyzeBtn.type = "button";
        analyzeBtn.className = "btn btn-xs";
        analyzeBtn.textContent = rules ? "📜 Rules / Analyze" : "✨ Analyze Rules";
        analyzeBtn.addEventListener("click", (e) => {
          e.stopPropagation();
          openChannelRulesModal(item.channel_id, item.title);
        });

        acts.append(selBtn, dlBtn, saveSrcBtn, setCatBtn, analyzeBtn);
        if (item.archived_grouped_sets || item.archived_rows || item.archived_bytes) {
          const viewBtn = document.createElement("button");
          viewBtn.type = "button";
          viewBtn.className = "btn btn-xs";
          viewBtn.textContent = "📂 View in Archive";
          viewBtn.addEventListener("click", (e) => {
            e.stopPropagation();
            state.source_channel_id = String(item.channel_id);
            if (els.archiveChannelSelect) els.archiveChannelSelect.value = state.source_channel_id;
            state.offset = 0;
            switchTab("archive");
            loadSets();
          });
          acts.appendChild(viewBtn);
        }
      }
      row.append(info, acts);
      listEl.appendChild(row);
    }
  };

  searchInp.addEventListener("input", (e) => {
    state.tgDialogSearch = e.target.value;
    renderDialogCards();
  });

  refreshBtn.addEventListener("click", async () => {
    refreshBtn.disabled = true;
    const orig = refreshBtn.textContent;
    refreshBtn.textContent = "Syncing...";
    try {
      const r = await fetch("/api/telegram/dialogs/refresh", { method: "POST" });
      const data = await r.json();
      if (!r.ok) throw new Error(data.detail || `HTTP ${r.status}`);
      state.tgDialogs = data.dialogs || [];
      state.tgDc = data.dc || {};
      state.tgDialogsRefreshedAt = data.refreshed_at || null;
      await loadTelegramChannels();
      updateSelectedBanner();
      renderDialogCards();
      showToast(`Loaded ${state.tgDialogs.length} channels & groups from Telegram`, "success");
    } catch (err) {
      showToast(`Refresh failed: ${err.message}`, "error");
    } finally {
      refreshBtn.disabled = false;
      refreshBtn.textContent = orig;
    }
  });

  renderDialogCards();

  const manualDrawer = document.createElement("details");
  manualDrawer.className = "manual-id-drawer";
  manualDrawer.innerHTML = `<summary>+ Manual Channel ID Entry</summary>`;
  const addForm = document.createElement("form");
  addForm.innerHTML = `
    <div class="modal-two-col">
      <label class="field"><span>Add / Update Channel ID</span><input type="number" id="tgAddId" required placeholder="-1001234567890" /></label>
      <label class="field"><span>Title</span><input type="text" id="tgAddTitle" placeholder="Channel name" /></label>
    </div>
    <div style="margin-top:8px;">
      <button class="btn btn-xs btn-secondary" type="submit">+ Save Source Channel</button>
    </div>
  `;
  addForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const cid = Number(addForm.querySelector("#tgAddId").value);
    const title = addForm.querySelector("#tgAddTitle").value.trim();
    const resp = await fetch("/api/telegram/channels", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ channel_id: cid, title, role: "source" }),
    });
    if (resp.ok) {
      showToast(`Saved channel ${cid}`, "success");
      await loadTelegramChannels();
      updateSelectedBanner();
      renderDialogCards();
    }
  });
  manualDrawer.appendChild(addForm);
  card.appendChild(manualDrawer);
  return card;
}

// ---------- Live Job Queue & WebSocket ----------

async function loadTelemetry() {
  try {
    const resp = await fetch("/api/system/telemetry", { cache: "no-store" });
    if (!resp.ok) return;
    const data = await resp.json();
    state.telemetry = {
      latest: data.latest || { rx_mb_s: 0, tx_mb_s: 0, iface: data.iface || "", timestamp: 0 },
      history: Array.isArray(data.history) ? data.history.slice(-60) : [],
      iface: data.iface || "",
      mode: data.mode || "",
    };
    renderTrafficSparkline();
  } catch {}
}

function applyTelemetryTick(msg) {
  const latest = msg.latest || { rx_mb_s: 0, tx_mb_s: 0, iface: msg.iface || "", timestamp: Date.now() / 1000 };
  const hist = Array.isArray(state.telemetry.history) ? state.telemetry.history.slice() : [];
  const lastHist = hist.length ? hist[hist.length - 1] : null;
  if (!lastHist || Number(lastHist.timestamp) !== Number(latest.timestamp)) {
    hist.push(latest);
    if (hist.length > 60) hist.splice(0, hist.length - 60);
  } else {
    hist[hist.length - 1] = latest;
  }
  state.telemetry = {
    ...state.telemetry,
    latest,
    history: hist,
    iface: msg.iface || latest.iface || state.telemetry.iface || "",
  };
  renderTrafficSparkline();
  if (msg.jobs_live) {
    applyJobsLiveMap(msg.jobs_live);
  }
}

function smoothTrafficSeries(rawPts, { alpha = 0.35, idleThreshold = 0.02, idleSnapTicks = 3 } = {}) {
  const out = [];
  let emaRx = 0;
  let emaTx = 0;
  let idleRxCount = 0;
  let idleTxCount = 0;
  for (let i = 0; i < rawPts.length; i++) {
    const rawRx = Math.max(0, Number(rawPts[i].rx_mb_s || 0));
    const rawTx = Math.max(0, Number(rawPts[i].tx_mb_s || 0));

    if (rawRx < idleThreshold) {
      idleRxCount += 1;
    } else {
      idleRxCount = 0;
    }
    if (rawTx < idleThreshold) {
      idleTxCount += 1;
    } else {
      idleTxCount = 0;
    }

    if (i === 0) {
      emaRx = rawRx < idleThreshold ? 0 : rawRx;
      emaTx = rawTx < idleThreshold ? 0 : rawTx;
    } else {
      emaRx = idleRxCount >= idleSnapTicks ? 0 : (alpha * rawRx + (1 - alpha) * emaRx);
      emaTx = idleTxCount >= idleSnapTicks ? 0 : (alpha * rawTx + (1 - alpha) * emaTx);
    }
    out.push({
      rx_mb_s: emaRx,
      tx_mb_s: emaTx,
    });
  }
  return out;
}

function buildSmoothSvgLinePath(coords, minY, maxY) {
  if (!coords.length) return "";
  if (coords.length === 1) return `M${coords[0][0]},${coords[0][1]}`;
  const clampY = (y) => Number(Math.max(minY, Math.min(maxY, y)).toFixed(1));
  const fmtX = (x) => Number(x.toFixed(1));
  let d = `M${fmtX(coords[0][0])},${clampY(coords[0][1])}`;
  for (let i = 0; i < coords.length - 1; i++) {
    const p0 = coords[Math.max(0, i - 1)];
    const p1 = coords[i];
    const p2 = coords[i + 1];
    const p3 = coords[Math.min(coords.length - 1, i + 2)];
    // Keep flat zero segments flush without spline wobble
    if (p1[1] >= maxY - 0.05 && p2[1] >= maxY - 0.05) {
      d += ` L${fmtX(p2[0])},${clampY(p2[1])}`;
      continue;
    }
    const cp1x = fmtX(p1[0] + (p2[0] - p0[0]) / 6);
    const cp1y = clampY(p1[1] + (p2[1] - p0[1]) / 6);
    const cp2x = fmtX(p2[0] - (p3[0] - p1[0]) / 6);
    const cp2y = clampY(p2[1] - (p3[1] - p1[1]) / 6);
    d += ` C${cp1x},${cp1y} ${cp2x},${cp2y} ${fmtX(p2[0])},${clampY(p2[1])}`;
  }
  return d;
}

function renderTrafficSparkline() {
  if (!els.trafficSparklineSvg) return;
  const latest = state.telemetry.latest || { rx_mb_s: 0, tx_mb_s: 0 };
  const iface = state.telemetry.iface || latest.iface || "";

  const rawHist = (state.telemetry.history || []).slice(-60);
  const padCount = Math.max(0, 60 - rawHist.length);
  const rawPts = [];
  for (let i = 0; i < padCount; i++) {
    rawPts.push({ rx_mb_s: 0, tx_mb_s: 0 });
  }
  let rawPeakRx = 0;
  let rawPeakTx = 0;
  for (const p of rawHist) {
    const r = Math.max(0, Number(p.rx_mb_s || 0));
    const t = Math.max(0, Number(p.tx_mb_s || 0));
    if (r > rawPeakRx) rawPeakRx = r;
    if (t > rawPeakTx) rawPeakTx = t;
    rawPts.push({ rx_mb_s: r, tx_mb_s: t });
  }

  const pts = smoothTrafficSeries(rawPts, { alpha: 0.35, idleThreshold: 0.02, idleSnapTicks: 3 });
  const lastSmoothed = pts.length ? pts[pts.length - 1] : { rx_mb_s: 0, tx_mb_s: 0 };
  const rxNow = Math.max(0, Number(rawHist.length ? lastSmoothed.rx_mb_s : (latest.rx_mb_s || 0)));
  const txNow = Math.max(0, Number(rawHist.length ? lastSmoothed.tx_mb_s : (latest.tx_mb_s || 0)));

  if (els.trafficRxVal) els.trafficRxVal.textContent = rxNow.toFixed(2);
  if (els.trafficTxVal) els.trafficTxVal.textContent = txNow.toFixed(2);
  if (els.trafficMetaLabel) {
    els.trafficMetaLabel.textContent = `${iface || "net"} · 60s smoothed`;
  }

  if (els.trafficStatusBadge && els.trafficStatusText) {
    const downActive = rxNow >= 0.05;
    const upActive = txNow >= 0.05;
    els.trafficStatusBadge.classList.remove("is-downloading", "is-uploading", "is-both", "is-idle");
    if (downActive && upActive) {
      els.trafficStatusBadge.classList.add("is-both");
      els.trafficStatusText.textContent = "Down & Up";
    } else if (downActive) {
      els.trafficStatusBadge.classList.add("is-downloading");
      els.trafficStatusText.textContent = "Downloading";
    } else if (upActive) {
      els.trafficStatusBadge.classList.add("is-uploading");
      els.trafficStatusText.textContent = "Uploading";
    } else {
      els.trafficStatusBadge.classList.add("is-idle");
      els.trafficStatusText.textContent = "Idle";
    }
  }

  const rawPeakVal = Math.max(rawPeakRx, rawPeakTx);
  const scaleMax = Math.max(1.0, rawPeakVal * 1.15);
  if (els.trafficScaleMax) {
    els.trafficScaleMax.textContent = `Peak ${rawPeakVal >= 10 ? rawPeakVal.toFixed(1) : rawPeakVal.toFixed(2)} MB/s`;
  }

  const W = 600;
  const topPad = 6;
  const baseY = 82;
  const plotH = baseY - topPad;
  const count = pts.length;

  const rxCoords = [];
  const txCoords = [];
  for (let i = 0; i < count; i++) {
    const x = count <= 1 ? W : (i / (count - 1)) * W;
    const rxY = baseY - Math.min(1, pts[i].rx_mb_s / scaleMax) * plotH;
    const txY = baseY - Math.min(1, pts[i].tx_mb_s / scaleMax) * plotH;
    rxCoords.push([Number(x.toFixed(1)), Number(rxY.toFixed(1))]);
    txCoords.push([Number(x.toFixed(1)), Number(txY.toFixed(1))]);
  }

  const rxLine = buildSmoothSvgLinePath(rxCoords, topPad, baseY);
  const txLine = buildSmoothSvgLinePath(txCoords, topPad, baseY);
  const toAreaPath = (linePath, coords) =>
    coords.length && linePath
      ? `${linePath} L${coords[coords.length - 1][0]},${baseY} L${coords[0][0]},${baseY} Z`
      : "";

  const midY = Math.round(topPad + plotH * 0.5);
  const rxAreaHtml = rawPeakRx > 0 ? `<path d="${toAreaPath(rxLine, rxCoords)}" fill="url(#trafficRxGrad)" />` : "";
  const txAreaHtml = rawPeakTx > 0 ? `<path d="${toAreaPath(txLine, txCoords)}" fill="url(#trafficTxGrad)" />` : "";

  els.trafficSparklineSvg.innerHTML = `
    <defs>
      <linearGradient id="trafficRxGrad" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0%" stop-color="var(--accent)" stop-opacity="0.24" />
        <stop offset="100%" stop-color="var(--accent)" stop-opacity="0.01" />
      </linearGradient>
      <linearGradient id="trafficTxGrad" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0%" stop-color="var(--green)" stop-opacity="0.24" />
        <stop offset="100%" stop-color="var(--green)" stop-opacity="0.01" />
      </linearGradient>
    </defs>
    <line x1="0" y1="${midY}" x2="${W}" y2="${midY}" stroke="var(--border)" stroke-dasharray="4 4" stroke-width="1" />
    <line x1="0" y1="${baseY}" x2="${W}" y2="${baseY}" stroke="var(--border-strong)" stroke-width="1" />
    ${rxAreaHtml}
    ${txAreaHtml}
    <path d="${rxLine}" fill="none" stroke="var(--accent)" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" />
    <path d="${txLine}" fill="none" stroke="var(--green)" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" />
  `;
}

function syncJobHeartbeatAnchor(job) {
  if (!job || job.id === undefined || job.id === null) return;
  if (job.status !== "running") {
    state._heartbeatAnchors.delete(job.id);
    return;
  }
  const age = job.last_activity_age_sec !== null && job.last_activity_age_sec !== undefined
    ? Math.max(0, Number(job.last_activity_age_sec))
    : 0;
  state._heartbeatAnchors.set(job.id, {
    baseAgeSec: age,
    syncedAtMs: Date.now(),
  });
}

function syncAllJobHeartbeatAnchors(jobs) {
  for (const job of jobs || []) {
    syncJobHeartbeatAnchor(job);
  }
}

function applyJobsLiveMap(jobsLive) {
  if (!jobsLive || typeof jobsLive !== "object") return;
  for (const [jidStr, live] of Object.entries(jobsLive)) {
    const jid = Number(jidStr);
    const job = state.jobs.find((j) => Number(j.id) === jid);
    if (!job || !live) continue;
    Object.assign(job, live);
    syncJobHeartbeatAnchor(job);
    if (state.activeTab === "jobs" && els.jobsListContainer) {
      const card = els.jobsListContainer.querySelector(`.job-card[data-job-id="${jid}"]`);
      if (card) {
        updateJobHeartbeatInPlace(card, job);
      }
    }
  }
}

function formatLivePhaseLabel(phase) {
  const p = String(phase || "").trim().toLowerCase();
  if (p === "downloading") return "Downloading";
  if (p === "packing_7z" || p === "packing") return "Packing 7z";
  if (p === "uploading" || p === "uploaded_volume") return "Uploading";
  if (p === "waiting_flood" || p === "flood_wait") return "FloodWait";
  if (p === "quota_wait") return "Quota Wait";
  if (p === "waiting_disk") return "Waiting Disk";
  if (p === "starting") return "Starting";
  if (p === "paused" || p === "paused_for_restart") return "Paused";
  if (!p) return "Working";
  return p.replace(/_/g, " ");
}

function computeClientHeartbeat(job) {
  const prog = job?.progress || {};
  const rawPhase = String(job?.live_phase || prog.stage || job?.status || "starting").trim().toLowerCase();
  const phaseLabel = formatLivePhaseLabel(rawPhase);
  const fileLabel = String(job?.live_file || prog.volume_name || "").trim();
  if (job?.status !== "running") {
    return {
      dotState: "idle",
      phaseLabel,
      speedText: "0.00 MB/s",
      ageText: job?.status === "paused" ? "Paused" : (job?.status === "paused_for_restart" ? "Paused for restart" : ""),
      fileLabel,
      badgeText: "",
    };
  }
  const anchor = state._heartbeatAnchors.get(job.id);
  const driftSec = anchor ? Math.max(0, Math.floor((Date.now() - anchor.syncedAtMs) / 1000)) : 0;
  const baseAge = anchor
    ? anchor.baseAgeSec
    : (job?.last_activity_age_sec !== null && job?.last_activity_age_sec !== undefined ? Number(job.last_activity_age_sec) : 0);
  const ageSec = Math.max(0, Math.round(baseAge + driftSec));
  const speedNum = Math.max(0, Number(job?.live_mb_s || 0));
  const speedText = (rawPhase === "packing_7z" || rawPhase === "packing") && speedNum > 0
    ? `+${speedNum.toFixed(2)} MB/s`
    : `${speedNum.toFixed(2)} MB/s`;

  const isIntentionalWait = rawPhase === "waiting_flood" || rawPhase === "flood_wait" || rawPhase === "quota_wait" || rawPhase === "waiting_disk";
  let dotState = "active";
  if (isIntentionalWait) {
    dotState = ageSec > 180 ? "stalled" : "quiet";
  } else if (ageSec <= 15) {
    dotState = "active";
  } else if (ageSec <= 60) {
    dotState = "quiet";
  } else {
    dotState = "stalled";
  }
  const badgeText =
    dotState === "stalled"
      ? "⚠ Possibly stalled"
      : (dotState === "quiet" && isIntentionalWait ? phaseLabel : (dotState === "quiet" ? "Quiet" : ""));
  return {
    dotState,
    phaseLabel,
    speedText,
    ageText: `Last activity ${ageSec}s ago`,
    fileLabel,
    badgeText,
  };
}

function buildJobHeartbeatInnerHtml(job) {
  const hb = computeClientHeartbeat(job);
  const filePart = hb.fileLabel
    ? `<span class="job-live-file mono" title="${escapeHtml(hb.fileLabel)}">${escapeHtml(hb.fileLabel)}</span>`
    : "";
  const agePart = hb.ageText
    ? `<span class="job-heartbeat-age">${escapeHtml(hb.ageText)}</span>`
    : "";
  const badgePart = hb.badgeText
    ? `<span class="heartbeat-badge state-${hb.dotState}">${escapeHtml(hb.badgeText)}</span>`
    : "";
  return `
    <span class="heartbeat-dot state-${hb.dotState}" aria-hidden="true"></span>
    <span class="job-heartbeat-phase">${escapeHtml(hb.phaseLabel)}</span>
    <span class="job-heartbeat-speed mono">${escapeHtml(hb.speedText)}</span>
    ${agePart}
    ${filePart}
    ${badgePart}
  `;
}

function updateJobHeartbeatInPlace(card, job) {
  if (!card || !job) return;
  const hbEl = card.querySelector(".job-live-heartbeat");
  if (!hbEl) return;
  hbEl.innerHTML = buildJobHeartbeatInnerHtml(job);
}

function renderJobFilesDrawerInnerHtml(jobId, data) {
  if (!data) {
    return '<div class="job-files-summary">Scanning temporary folders...</div>';
  }
  const files = Array.isArray(data.files) ? data.files : [];
  const totalBytes = Number(data.total_bytes || 0);
  const totalFiles = Number(data.total_files || 0);
  const lastFsAge =
    data.last_fs_activity_age_sec !== null && data.last_fs_activity_age_sec !== undefined
      ? ` · Last disk write ${Math.round(Number(data.last_fs_activity_age_sec))}s ago`
      : "";
  const summaryHtml = `<div class="job-files-summary">${totalFiles} file(s) · ${escapeHtml(formatBytes(totalBytes))}${escapeHtml(lastFsAge)}</div>`;
  if (!files.length) {
    return `${summaryHtml}<div class="subtitle">No active temporary files currently on disk for this job.</div>`;
  }
  const rowsHtml = files
    .map((f) => {
      const growing = Boolean(f.is_growing);
      const deltaNum = Number(f.delta_mb_s || 0);
      const deltaLabel = growing ? `+${deltaNum.toFixed(2)} MB/s` : "—";
      const ageLabel = `${Math.max(0, Math.round(Number(f.age_sec || 0)))}s ago`;
      return `
        <div class="job-file-row">
          <span class="job-file-area">${escapeHtml(f.area || "staging")}</span>
          <span class="job-file-path mono" title="${escapeHtml(f.rel_path || "")}">${escapeHtml(f.rel_path || "")}</span>
          <span class="job-file-size mono">${escapeHtml(formatBytes(Number(f.size_bytes || 0)))}</span>
          <span class="job-file-delta ${growing ? "" : "is-static"} mono">${deltaLabel}</span>
          <span class="job-file-age mono">${ageLabel}</span>
        </div>
      `;
    })
    .join("");
  return `${summaryHtml}${rowsHtml}`;
}

async function fetchJobActivity(jobId) {
  const jid = Number(jobId);
  if (!jid || state.jobActivityPending.has(jid)) return;
  state.jobActivityPending.add(jid);
  try {
    const resp = await fetch(`/api/jobs/${jid}/activity?limit=20`, { cache: "no-store" });
    if (!resp.ok) return;
    const data = await resp.json();
    state.jobActivityCache.set(jid, data);
    state.jobActivityFetchedAt.set(jid, Date.now());
    if (state.activeTab === "jobs" && els.jobsListContainer) {
      const drawer = els.jobsListContainer.querySelector(`.job-files-drawer[data-files-job-id="${jid}"]`);
      if (drawer && !drawer.hidden) {
        const prevScroll = drawer.scrollTop;
        drawer.innerHTML = renderJobFilesDrawerInnerHtml(jid, data);
        drawer.scrollTop = prevScroll;
      }
    }
  } catch {} finally {
    state.jobActivityPending.delete(jid);
  }
}

function pollExpandedJobFiles() {
  if (state.activeTab !== "jobs" || document.visibilityState === "hidden") return;
  if (!state.expandedJobFiles.size) return;
  const now = Date.now();
  for (const jid of Array.from(state.expandedJobFiles)) {
    const job = state.jobs.find(j => Number(j.id) === Number(jid));
    if (!job) {
      state.expandedJobFiles.delete(jid);
      state.jobActivityCache.delete(jid);
      state.jobActivityFetchedAt.delete(jid);
      continue;
    }
    if (!matchesQueueFilters(job)) continue;
    const lastTs = state.jobActivityFetchedAt.get(jid) || 0;
    if (now - lastTs < 1500) continue;
    fetchJobActivity(jid);
  }
}

function startJobUiTimers() {
  if (!state._heartbeatTickTimer) {
    state._heartbeatTickTimer = setInterval(() => {
      if (state.activeTab !== "jobs" || document.visibilityState === "hidden") return;
      if (!els.jobsListContainer) return;
      for (const card of els.jobsListContainer.querySelectorAll('.job-card[data-job-status="running"]')) {
        const jid = Number(card.dataset.jobId);
        const job = state.jobs.find((j) => Number(j.id) === jid);
        if (job) {
          updateJobHeartbeatInPlace(card, job);
        }
      }
    }, 1000);
  }
  if (!state._jobFilesPollTimer) {
    state._jobFilesPollTimer = setInterval(pollExpandedJobFiles, 2000);
  }
}

async function loadJobs() {
  const resp = await fetch("/api/jobs", { cache: "no-store" });
  if (!resp.ok) return;
  const data = await resp.json();
  state.jobs = data.jobs || [];
  syncAllJobHeartbeatAnchors(state.jobs);
  updateLatestLinkButton();
  renderNavTabs();
  if (state.activeTab === "jobs") {
    renderJobsList();
  }
}

function updateLatestLinkButton() {
  if (state.latestUploadedLink) {
    els.copyLatestLinkBtn.disabled = false;
    return;
  }
  for (const j of state.jobs) {
    const vols = j.progress?.volumes || [];
    if (vols.length && vols[vols.length - 1].web_link) {
      state.latestUploadedLink = vols[vols.length - 1].web_link;
      els.copyLatestLinkBtn.disabled = false;
      return;
    }
    if (j.progress?.latest_link) {
      state.latestUploadedLink = j.progress.latest_link;
      els.copyLatestLinkBtn.disabled = false;
      return;
    }
  }
}

function getJobLane(job) {
  if (job?.lane) return job.lane;
  if (job?.progress?.lane) return job.progress.lane;
  return job?.site_key === "telegram" ? "telegram" : "external";
}

function formatDurationSec(totalSec) {
  const s = Math.max(0, Math.round(Number(totalSec) || 0));
  if (s <= 0) return "";
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  const remS = s % 60;
  if (m < 60) return remS ? `${m}m ${remS}s` : `${m}m`;
  const h = Math.floor(m / 60);
  const remM = m % 60;
  return remM ? `${h}h ${remM}m` : `${h}h`;
}

function buildJobProgressBits(job) {
  const prog = job.progress || {};
  const progBits = [];
  if (prog.stage) progBits.push(`Stage: ${prog.stage}`);
  if (prog.links_total) progBits.push(`Link ${prog.link_index}/${prog.links_total}`);
  if (prog.links_failed) progBits.push(`${prog.links_failed} link errors`);
  if (prog.batch_num) progBits.push(`Batch #${String(prog.batch_num).padStart(4, "0")}`);
  if (prog.wave !== undefined && prog.waves_total !== undefined) {
    progBits.push(`Wave ${prog.wave}/${prog.waves_total}`);
  }
  if (prog.file_index !== undefined && prog.files_total !== undefined) {
    progBits.push(`File ${prog.file_index}/${prog.files_total}`);
  }
  if (prog.volume_name) progBits.push(prog.volume_name);
  if (prog.thread_msg_id) {
    progBits.push(
      `Thread ${prog.thread_label || `#${prog.thread_msg_id}`}: ${prog.thread_replies_scanned || 0}/${prog.thread_replies_total || "?"} replies (${prog.thread_media_kept || 0} media kept)`
    );
  }
  if (prog.sets_total !== undefined) progBits.push(`Sets ${prog.sets_completed || 0}/${prog.sets_total}`);
  if (prog.mirrored !== undefined && prog.total !== undefined) {
    const failNote = prog.failed ? ` (${prog.failed} failed)` : "";
    progBits.push(`Mirrored: ${prog.mirrored}/${prog.total}${failNote}`);
  }
  if (prog.media_thumbs_extracted !== undefined) progBits.push(`Thumbs: ${prog.media_thumbs_extracted}`);
  if (prog.thumb_mb !== undefined) progBits.push(`${prog.thumb_mb} MB`);
  if (prog.percent !== undefined && prog.percent !== null) progBits.push(`${prog.percent}%`);
  if (prog.mb_per_sec !== undefined && Number(prog.mb_per_sec) > 0) progBits.push(`${prog.mb_per_sec} MB/s`);
  if (prog.eta_seconds !== undefined && Number(prog.eta_seconds) > 0) {
    progBits.push(`ETA ${formatDurationSec(prog.eta_seconds)}`);
  }
  if (prog.active_workers !== undefined && Number(prog.active_workers) > 1) {
    progBits.push(`${prog.active_workers} workers`);
  }
  if (prog.status_text && prog.stage === "quota_wait") progBits.push(prog.status_text);
  return progBits;
}

function formatJobStageLabel(prog, job) {
  if (prog.stage === "quota_wait" && prog.status_text) return prog.status_text;
  if (job.status === "paused_for_restart" || prog.stage === "restarting") {
    return "Paused for restart (auto-resuming from checkpoint)";
  }
  return prog.stage || job.status;
}

function computeJobProgressMetrics(job) {
  const prog = job.progress || {};
  const hasPct = prog.percent !== undefined && prog.percent !== null && !Number.isNaN(Number(prog.percent));
  const pct = job.status === "completed" ? 100 : hasPct ? Math.max(0, Math.min(100, Number(prog.percent))) : (job.status === "running" ? 12 : 0);
  const fillClass =
    job.status === "completed" ? "succeeded" :
    job.status === "failed" || job.status === "cancelled" ? "failed" :
    (job.status === "paused" || job.status === "paused_for_restart") ? "paused" : "";
  const pctLabel = hasPct || job.status === "completed" ? `${Math.round(pct)}%` : "Working...";
  const speedBit = prog.mb_per_sec && Number(prog.mb_per_sec) > 0 ? ` · ${prog.mb_per_sec} MB/s` : "";
  const etaBit = prog.eta_seconds && Number(prog.eta_seconds) > 0 ? ` · ETA ${formatDurationSec(prog.eta_seconds)}` : "";
  return { prog, hasPct, pct, fillClass, pctLabel: `${pctLabel}${speedBit}${etaBit}` };
}

function getJobDisplayMeta(job) {
  const params = job?.params || {};
  let displayName = String(job?.display_name || "").trim();
  if (!displayName) {
    if (job?.site_key === "telegram") {
      const chId = params.channel_id;
      const t = String(params.channel_title || "").trim();
      displayName = t ? (chId ? `${t} (${chId})` : t) : (chId ? `Channel ${chId}` : "Telegram Sync");
    } else {
      displayName = String(params.creator_override || params.set_title || params.creator_name || job?.site_key || `Job #${job?.id || ""}`).trim();
    }
  }
  let tooltip = String(job?.display_tooltip || "").trim();
  if (!tooltip) {
    const extra = [displayName];
    if (params.channel_id && !displayName.includes(String(params.channel_id))) {
      extra.push(`ID: ${params.channel_id}`);
    }
    if (params.urls) extra.push(String(params.urls).split(/\r?\n/)[0] || "");
    if (params.source_url) extra.push(String(params.source_url));
    tooltip = extra.filter(Boolean).join("\n");
  }
  return { displayName, tooltip };
}

function updateJobCardInPlace(job) {
  if (!job || state.activeTab !== "jobs") return false;
  const card = els.jobsListContainer.querySelector(`.job-card[data-job-id="${job.id}"]`);
  if (!card) return false;
  if (card.dataset.jobStatus !== String(job.status || "")) return false;
  if (Boolean(job.error_text) !== Boolean(card.querySelector(".badge.danger"))) return false;
  const { displayName, tooltip } = getJobDisplayMeta(job);
  const nameEl = card.querySelector(".job-display-name");
  if (nameEl) {
    nameEl.textContent = displayName;
    nameEl.title = tooltip;
  }
  const { prog, pct, fillClass, pctLabel } = computeJobProgressMetrics(job);
  const summaryEl = card.querySelector(".job-prog-summary");
  if (summaryEl) {
    summaryEl.textContent = buildJobProgressBits(job).join(" · ");
  }
  const stageEl = card.querySelector(".job-progress-stage");
  if (stageEl) stageEl.textContent = formatJobStageLabel(prog, job);
  const pctEl = card.querySelector(".job-progress-pct");
  if (pctEl) pctEl.textContent = pctLabel;
  const fillEl = card.querySelector(".job-progress-fill");
  if (fillEl) {
    fillEl.className = `job-progress-fill ${fillClass}`.trim();
    fillEl.style.width = `${pct}%`;
  }
  updateJobHeartbeatInPlace(card, job);
  return true;
}

function matchesQueueFilters(job) {
  if (state.jobLaneFilter && getJobLane(job) !== state.jobLaneFilter) return false;
  if (state.jobStatusFilter === "active") {
    return ["queued", "running", "paused", "paused_for_restart"].includes(job.status);
  }
  if (state.jobStatusFilter === "finished") {
    return ["completed", "failed", "cancelled"].includes(job.status);
  }
  return true;
}

function updateQueueMonitor() {
  for (const button of document.querySelectorAll("[data-job-lane]")) {
    const lane = button.dataset.jobLane;
    const jobs = state.jobs.filter(job => getJobLane(job) === lane);
    const active = jobs.find(job => job.status === "running");
    const queued = jobs.filter(job => job.status === "queued").length;
    const paused = jobs.filter(job => ["paused", "paused_for_restart"].includes(job.status)).length;
    button.setAttribute("aria-pressed", String(state.jobLaneFilter === lane));
    button.classList.toggle("running", Boolean(active));
    const label = active ? getJobDisplayMeta(active).displayName : "Idle";
    button.querySelector("span").textContent = label;
    button.title = `Filter by lane · ${label}`;
    button.querySelector("small").textContent = `${queued} queued · ${paused} paused`;
  }
}

function attachJobLog(card, job, lines) {
  const drawer = document.createElement("details");
  drawer.className = "job-log-drawer";
  const expand = state.jobLogOpen.get(job.id) ?? (job.status === "running" || job.status === "failed");
  const summary = document.createElement("summary");
  summary.textContent = "Job log";
  const pre = document.createElement("pre");
  pre.className = "job-log-box";
  pre.dataset.logJobId = String(job.id);
  pre.textContent = lines.slice(-100).join("\n");
  drawer.append(summary, pre);
  card.appendChild(drawer);
  drawer.open = expand;
  drawer.addEventListener("toggle", () => {
    if (!drawer.isConnected) return;
    if (drawer.open !== expand || state.jobLogOpen.has(job.id)) state.jobLogOpen.set(job.id, drawer.open);
    if (drawer.open) pre.scrollTop = pre.scrollHeight;
  });
}

function renderJobsList() {
  updateQueueMonitor();
  els.jobsListContainer.innerHTML = "";
  if (state.jobLogOpen.size) {
    const ids = new Set(state.jobs.map(job => job.id));
    for (const id of state.jobLogOpen.keys()) if (!ids.has(id)) state.jobLogOpen.delete(id);
  }
  const filteredJobs = state.jobs.filter(matchesQueueFilters);
  filteredJobs.sort((a, b) => Number(b.status === "running") - Number(a.status === "running"));
  if (!filteredJobs.length) {
    const empty = document.createElement("div");
    empty.className = "empty-state";
    empty.textContent = state.jobs.length
      ? "No jobs match the current filters."
      : "No jobs yet. Pick a site tab above to launch a sync or download!";
    els.jobsListContainer.appendChild(empty);
    return;
  }

  for (const job of filteredJobs) {
    const card = document.createElement("div");
    card.className = "job-card";
    card.dataset.jobId = String(job.id);
    card.dataset.jobStatus = String(job.status || "");

    const statusClass =
      job.status === "completed" ? "status-succeeded" :
      job.status === "failed" || job.status === "cancelled" ? "status-failed" :
      (job.status === "paused" || job.status === "paused_for_restart") ? "status-paused" : "status-running";
    const statusLabel =
      job.status === "paused_for_restart" ? "PAUSED (RESTART)" : String(job.status || "").toUpperCase();

    const lane = getJobLane(job);
    const laneLabel = lane === "telegram" ? "TG Lane" : "External Lane";
    const laneClass = lane === "telegram" ? "lane-tg" : "lane-ext";
    const progBits = buildJobProgressBits(job);
    const { displayName, tooltip } = getJobDisplayMeta(job);

    const header = document.createElement("div");
    header.className = "panel-header-row job-card-header";
    header.style.marginBottom = "8px";
    header.innerHTML = `
      <div class="job-card-head-main">
        <div class="card-title-row">
          <strong>Job #${job.id}</strong>
          <span class="badge lane-badge ${laneClass}">${laneLabel}</span>
          <span class="badge">${escapeHtml(job.site_key)}</span>
          <span class="badge">${escapeHtml(job.job_type)} → ${escapeHtml(job.destination)}</span>
          <span class="badge ${statusClass}">${escapeHtml(statusLabel)}</span>
          <span class="subtitle job-prog-summary">${escapeHtml(progBits.join(" · "))}</span>
        </div>
        <div class="job-display-name" title="${escapeHtml(tooltip)}">${escapeHtml(displayName)}</div>
      </div>
    `;

    const actions = document.createElement("div");
    actions.className = "header-actions";
    if (job.status === "running" || job.status === "queued") {
      const pauseBtn = document.createElement("button");
      pauseBtn.type = "button";
      pauseBtn.className = "btn btn-xs";
      pauseBtn.textContent = "⏸ Pause";
      pauseBtn.addEventListener("click", () => jobAction(job.id, "pause"));
      actions.appendChild(pauseBtn);
    }
    if (job.status === "paused") {
      const resBtn = document.createElement("button");
      resBtn.type = "button";
      resBtn.className = "btn btn-xs btn-primary";
      resBtn.textContent = "▶ Resume";
      resBtn.addEventListener("click", () => jobAction(job.id, "resume"));
      actions.appendChild(resBtn);
    }
    if (job.status === "running" || job.status === "queued" || job.status === "paused" || job.status === "paused_for_restart") {
      const cancelBtn = document.createElement("button");
      cancelBtn.type = "button";
      cancelBtn.className = "btn btn-xs btn-danger";
      cancelBtn.textContent = "✕ Cancel";
      cancelBtn.addEventListener("click", () => jobAction(job.id, "cancel"));
      actions.appendChild(cancelBtn);
    }
    if (job.status === "failed" || job.status === "cancelled") {
      const retryBtn = document.createElement("button");
      retryBtn.type = "button";
      retryBtn.className = "btn btn-xs btn-primary";
      const hasCkpt = job.checkpoint && Object.keys(job.checkpoint).length > 0;
      retryBtn.title = hasCkpt
        ? "Re-queue job resuming from saved checkpoint"
        : "Re-queue job with same parameters";
      retryBtn.textContent = "↻ Retry";
      retryBtn.addEventListener("click", () => jobAction(job.id, "retry"));
      actions.appendChild(retryBtn);
    }
    header.appendChild(actions);
    card.appendChild(header);

    const { prog, hasPct, pct, fillClass, pctLabel } = computeJobProgressMetrics(job);
    if (job.status === "running" || job.status === "paused" || job.status === "paused_for_restart" || job.status === "completed" || hasPct) {
      const pWrap = document.createElement("div");
      pWrap.className = "job-progress-wrap";
      pWrap.innerHTML = `
        <div class="job-progress-row">
          <span class="job-progress-stage">${escapeHtml(formatJobStageLabel(prog, job))}</span>
          <span class="job-progress-pct">${pctLabel}</span>
        </div>
        <div class="job-progress-track">
          <div class="job-progress-fill ${fillClass}" style="width:${pct}%"></div>
        </div>
      `;
      card.appendChild(pWrap);
    }

    if (job.status === "running" || job.status === "paused" || job.status === "paused_for_restart") {
      const hb = document.createElement("div");
      hb.className = "job-live-heartbeat";
      hb.innerHTML = buildJobHeartbeatInnerHtml(job);
      card.appendChild(hb);

      const filesSec = document.createElement("div");
      filesSec.className = "job-files-section";
      const isExpanded = state.expandedJobFiles.has(job.id);
      const toggleRow = document.createElement("div");
      toggleRow.className = "job-files-toggle-row";
      const toggleBtn = document.createElement("button");
      toggleBtn.type = "button";
      toggleBtn.className = "btn btn-xs btn-secondary job-files-toggle";
      toggleBtn.setAttribute("aria-expanded", isExpanded ? "true" : "false");
      toggleBtn.textContent = isExpanded ? "▾ Live Files" : "📂 Live Files";
      toggleRow.appendChild(toggleBtn);
      filesSec.appendChild(toggleRow);

      const drawer = document.createElement("div");
      drawer.className = "job-files-drawer";
      drawer.dataset.filesJobId = String(job.id);
      drawer.hidden = !isExpanded;
      if (isExpanded) drawer.innerHTML = renderJobFilesDrawerInnerHtml(job.id, state.jobActivityCache.get(job.id) || null);
      filesSec.appendChild(drawer);

      toggleBtn.addEventListener("click", () => {
        const nextOpen = !state.expandedJobFiles.has(job.id);
        if (nextOpen) {
          state.expandedJobFiles.add(job.id);
          drawer.hidden = false;
          toggleBtn.setAttribute("aria-expanded", "true");
          toggleBtn.textContent = "▾ Live Files";
          drawer.innerHTML = renderJobFilesDrawerInnerHtml(job.id, state.jobActivityCache.get(job.id) || null);
          fetchJobActivity(job.id);
        } else {
          state.expandedJobFiles.delete(job.id);
          drawer.hidden = true;
          toggleBtn.setAttribute("aria-expanded", "false");
          toggleBtn.textContent = "📂 Live Files";
        }
      });

      card.appendChild(filesSec);
    }

    if (job.error_text) {
      const err = document.createElement("div");
      err.className = "badge danger";
      err.style.whiteSpace = "normal";
      err.style.marginTop = "6px";
      err.textContent = job.error_text;
      card.appendChild(err);
    }

    if (prog.volumes && prog.volumes.length) {
      const vRow = document.createElement("div");
      vRow.className = "header-actions";
      vRow.style.marginTop = "8px";
      for (const v of prog.volumes) {
        const a = document.createElement("a");
        a.className = "btn btn-xs btn-primary";
        a.href = v.web_link;
        a.target = "_blank";
        a.rel = "noopener noreferrer";
        a.textContent = `🔗 ${v.volume_name}`;
        vRow.appendChild(a);
      }
      card.appendChild(vRow);
    }

    if (job.logs?.length) attachJobLog(card, job, job.logs);

    els.jobsListContainer.appendChild(card);
    if (state.expandedJobFiles.has(job.id) && !state.jobActivityCache.has(job.id)) {
      fetchJobActivity(job.id);
    }
  }
}

function appendJobLogIncremental(jobId, line) {
  if (state.activeTab !== "jobs") return;
  const existingPre = els.jobsListContainer.querySelector(`pre.job-log-box[data-log-job-id="${jobId}"]`);
  if (existingPre) {
    const wasNearBottom = existingPre.scrollHeight - existingPre.scrollTop - existingPre.clientHeight < 28;
    const lines = existingPre.textContent ? existingPre.textContent.split("\n") : [];
    lines.push(line);
    if (lines.length > 100) lines.shift();
    existingPre.textContent = lines.join("\n");
    if (wasNearBottom) {
      existingPre.scrollTop = existingPre.scrollHeight;
    }
    return;
  }
  const card = els.jobsListContainer.querySelector(`.job-card[data-job-id="${jobId}"]`);
  if (card) {
    const job = state.jobs.find(item => item.id === jobId);
    if (job) attachJobLog(card, job, [line]);
  }
}

async function jobAction(jobId, action) {
  const resp = await fetch(`/api/jobs/${jobId}/${action}`, { method: "POST" });
  if (!resp.ok) {
    const err = await resp.json().catch(() => ({}));
    showToast(err.detail || `Failed to ${action} job #${jobId}`, "error");
    return;
  }
  if (action === "retry") {
    showToast(`Re-queued Job #${jobId}`, "success");
  }
  await loadJobs();
}

async function restartServer() {
  if (state.restartingServer) return;
  const ok = window.confirm(
    "Restart the tg_archiver server now?\n\nActive jobs will gracefully pause, save their checkpoint, and automatically resume once the server comes back online (user-paused jobs stay paused)."
  );
  if (!ok) return;

  state.restartingServer = true;
  const prevBootId = state.bootId;
  if (els.restartServerBtn) els.restartServerBtn.disabled = true;
  if (els.serverRestartBanner) {
    els.serverRestartBanner.classList.remove("ready");
    els.serverRestartBanner.hidden = false;
  }
  if (els.serverRestartText) {
    els.serverRestartText.textContent = "🔄 Restarting server... waiting for it to come back online.";
  }
  showToast("Restarting server...", "info");

  try {
    const resp = await fetch("/api/system/restart", { method: "POST" });
    if (resp.status === 401) {
      window.location.href = "/login";
      return;
    }
    if (!resp.ok) {
      throw new Error(`HTTP ${resp.status}`);
    }
  } catch (err) {
    state.restartingServer = false;
    if (els.restartServerBtn) els.restartServerBtn.disabled = false;
    if (els.serverRestartBanner) els.serverRestartBanner.hidden = true;
    showToast(`Failed to restart server: ${err.message}`, "error");
    return;
  }

  try {
    if (state.ws && state.ws.readyState <= WebSocket.OPEN) {
      state.ws.close(1000, "Server restarting");
    }
  } catch {}

  let sawDown = false;
  let recovered = false;
  const deadline = Date.now() + 35000;
  await new Promise((r) => setTimeout(r, 900));

  while (Date.now() < deadline) {
    try {
      const pollResp = await fetch("/api/system/status", { cache: "no-store" });
      if (pollResp.status === 401) {
        window.location.href = "/login";
        return;
      }
      if (pollResp.ok) {
        const data = await pollResp.json();
        const newBootId = data.boot_id || null;
        if ((prevBootId && newBootId && newBootId !== prevBootId) || (sawDown && !prevBootId)) {
          state.bootId = newBootId;
          recovered = true;
          break;
        }
      } else {
        sawDown = true;
      }
    } catch {
      sawDown = true;
    }
    await new Promise((r) => setTimeout(r, 1200));
  }

  state.restartingServer = false;
  if (els.restartServerBtn) els.restartServerBtn.disabled = false;

  if (recovered) {
    if (els.serverRestartBanner) els.serverRestartBanner.classList.add("ready");
    if (els.serverRestartText) {
      els.serverRestartText.textContent = "✅ Server is back online! Refreshing live status & jobs...";
    }
    showToast("Server restarted and back online!", "success");
    await Promise.all([loadSystemStatus(), loadJobs(), loadHostedMedia()]);
    if (!state.ws || state.ws.readyState > WebSocket.OPEN) {
      connectWebSocket();
    }
    setTimeout(() => {
      if (els.serverRestartBanner) els.serverRestartBanner.hidden = true;
    }, 4000);
  } else {
    if (els.serverRestartText) {
      els.serverRestartText.textContent =
        "⚠ Server restart timed out waiting for a new process. Try reloading the page.";
    }
    showToast("Server restart check timed out. Try refreshing.", "error");
  }
}

function setWsPillState(label, connected) {
  if (!els.wsStatusPill) return;
  els.wsStatusPill.title = `WebSocket: ${label}`;
  els.wsStatusPill.innerHTML = `<span class="ws-prefix">WS: </span>${escapeHtml(label)}`;
  els.wsStatusPill.classList.toggle("connected", Boolean(connected));
  els.wsStatusPill.classList.toggle("disconnected", !connected);
}

function resyncQueueAndTelemetryNow() {
  loadJobs();
  loadTelemetry();
  if (state.activeTab === "jobs" && state.expandedJobFiles.size) {
    pollExpandedJobFiles();
  }
}

function resyncOnWakeup() {
  if (document.visibilityState === "hidden") return;
  const now = Date.now();
  if (now - (state._lastWakeResyncAt || 0) < 400) return;
  state._lastWakeResyncAt = now;
  resyncQueueAndTelemetryNow();
  loadSystemStatus();
  const ws = state.ws;
  const stale = now - (state.wsLastMsgAt || 0) > 2500;
  if (!ws || ws.readyState === WebSocket.CLOSED || ws.readyState === WebSocket.CLOSING || stale) {
    setWsPillState("Reconnecting", false);
    connectWebSocket({ force: true });
  }
}

function startWsWatchdog() {
  if (state._wsWatchdogTimer) return;
  state._wsWatchdogTimer = setInterval(() => {
    if (state.restartingServer || document.visibilityState === "hidden") return;
    const now = Date.now();
    const ws = state.ws;
    if (!ws || ws.readyState === WebSocket.CLOSED || ws.readyState === WebSocket.CLOSING) {
      return;
    }
    if (ws.readyState === WebSocket.CONNECTING && (now - (state.wsConnectStartedAt || 0)) <= 4500) {
      return;
    }
    if ((now - (state.wsLastMsgAt || 0)) > 5000) {
      setWsPillState("Reconnecting", false);
      connectWebSocket({ force: true });
      resyncQueueAndTelemetryNow();
    }
  }, 1500);
}

function connectWebSocket({ force = false } = {}) {
  if (state.wsReconnectTimer) {
    clearTimeout(state.wsReconnectTimer);
    state.wsReconnectTimer = null;
  }
  const existing = state.ws;
  if (existing && !force && (existing.readyState === WebSocket.OPEN || existing.readyState === WebSocket.CONNECTING)) {
    return;
  }
  if (existing) {
    existing.__superseded = true;
    try {
      existing.close(1000, "Superseded");
    } catch {}
  }

  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(`${proto}//${location.host}/ws/jobs`);
  state.ws = ws;
  state.wsConnectStartedAt = Date.now();
  setWsPillState("Connecting...", false);

  ws.onopen = () => {
    if (ws.__superseded) return;
    state.wsLastMsgAt = Date.now();
    state.wsReconnectAttempts = 0;
    setWsPillState("Live", true);
  };

  ws.onclose = (ev) => {
    if (ws.__superseded) return;
    if (ev && ev.code === 4401) {
      window.location.href = "/login";
      return;
    }
    setWsPillState("Reconnecting", false);
    const attempt = Math.min(4, Number(state.wsReconnectAttempts || 0));
    state.wsReconnectAttempts = attempt + 1;
    const delayMs = Math.min(6000, 1000 * (2 ** attempt));
    state.wsReconnectTimer = setTimeout(() => {
      connectWebSocket({ force: true });
    }, delayMs);
  };

  ws.onerror = () => {
    if (ws.__superseded) return;
    setWsPillState("Reconnecting", false);
  };

  ws.onmessage = (ev) => {
    if (ws.__superseded) return;
    state.wsLastMsgAt = Date.now();
    let msg;
    try {
      msg = JSON.parse(ev.data);
    } catch {
      return;
    }
    if (msg.type === "init") {
      state.jobs = msg.jobs || [];
      syncAllJobHeartbeatAnchors(state.jobs);
      if (msg.concurrency && els.parallelExternalLaneToggle) {
        els.parallelExternalLaneToggle.checked = Boolean(msg.concurrency.parallel_external_lane);
      }
      if (msg.telemetry) {
        state.telemetry = {
          latest: msg.telemetry.latest || { rx_mb_s: 0, tx_mb_s: 0, iface: msg.telemetry.iface || "", timestamp: 0 },
          history: Array.isArray(msg.telemetry.history) ? msg.telemetry.history.slice(-60) : [],
          iface: msg.telemetry.iface || "",
          mode: msg.telemetry.mode || "",
        };
        renderTrafficSparkline();
      }
      if (msg.jobs_live) {
        applyJobsLiveMap(msg.jobs_live);
      }
      updateDiskUI(msg.disk);
      updateLatestLinkButton();
      renderNavTabs();
      if (state.activeTab === "jobs") renderJobsList();
    } else if (msg.type === "telemetry") {
      applyTelemetryTick(msg);
    } else if (msg.type === "worker_concurrency") {
      if (els.parallelExternalLaneToggle && msg.parallel_external_lane !== undefined) {
        els.parallelExternalLaneToggle.checked = Boolean(msg.parallel_external_lane);
      }
    } else if (msg.type === "heartbeat") {
      updateDiskUI(msg.disk);
    } else if (msg.type === "job_created" || msg.type === "job_updated") {
      upsertLocalJob(msg.job, { progressOnly: false });
      if (msg.job?.status === "completed") {
        loadSystemStatus();
        loadSets();
      }
    } else if (msg.type === "job_progress") {
      if (msg.progress?.latest_link) {
        state.latestUploadedLink = msg.progress.latest_link;
        els.copyLatestLinkBtn.disabled = false;
      }
      if (msg.job) upsertLocalJob(msg.job, { progressOnly: true });
    } else if (msg.type === "job_log") {
      const target = state.jobs.find((j) => j.id === msg.job_id);
      if (target) {
        target.logs = target.logs || [];
        target.logs.push(msg.line);
        if (target.logs.length > 100) target.logs.shift();
        syncJobHeartbeatAnchor({ ...target, last_activity_age_sec: 0 });
        appendJobLogIncremental(msg.job_id, msg.line);
      }
    } else if (msg.type === "disk_guard_paused") {
      showToast(msg.message || "Disk Space Guard paused jobs!", "error");
      if (msg.job) upsertLocalJob(msg.job);
      loadJobs();
      loadSystemStatus();
    } else if (msg.type === "hosted_media_updated" || msg.type === "hosted_media_purged") {
      loadHostedMedia();
      loadSystemStatus();
    }
  };
}

function upsertLocalJob(job, opts = {}) {
  if (!job) return;
  syncJobHeartbeatAnchor(job);
  const idx = state.jobs.findIndex((j) => j.id === job.id);
  const previous = state.jobs[idx];
  if (idx >= 0) {
    job.logs = job.logs || state.jobs[idx].logs || [];
    state.jobs[idx] = job;
  } else {
    job.logs = job.logs || [];
    state.jobs.unshift(job);
  }
  updateLatestLinkButton();
  renderNavTabs();
  if (state.activeTab === "jobs") {
    const sameLane = previous && getJobLane(previous) === getJobLane(job);
    const stayedHidden = sameLane && !matchesQueueFilters(previous) && !matchesQueueFilters(job);
    if (stayedHidden || (sameLane && updateJobCardInPlace(job))) {
      if (previous.status !== job.status || getJobDisplayMeta(previous).displayName !== getJobDisplayMeta(job).displayName) {
        updateQueueMonitor();
      }
      return;
    }
    renderJobsList();
  }
}

// ---------- File Drop & Media Host (Phase 3.5) ----------

function setSelectedDropFiles(entries, isFolder, directories = []) {
  if (state.uploadAbort && entries.length) return;
  state.dropDirectories = directories;
  if (entries.length) els.startUploadBtn.textContent = "⬆ Start Upload";
  state.dropFiles = entries;
  state.dropIsFolder = isFolder;
  if (!entries.length) {
    els.dropSelectionInfo.hidden = true;
    els.startUploadBtn.disabled = true;
    els.clearUploadSelectionBtn.hidden = true;
    return;
  }
  const totalBytes = entries.reduce((sum, e) => sum + e.file.size, 0);
  els.dropSelectionInfo.hidden = false;
  els.dropSelectionInfo.textContent = `Selected ${entries.length} file(s) · ${formatBytes(totalBytes)}${
    isFolder ? " (Folder bundle)" : ""
  }`;
  if (!els.dropBundleName.value.trim() && isFolder && entries[0].relpath.includes("/")) {
    els.dropBundleName.value = entries[0].relpath.split("/")[0];
  }
  els.startUploadBtn.disabled = false;
  els.clearUploadSelectionBtn.hidden = false;
}

async function readDroppedDataTransfer(dt) {
  const results = [];
  const items = dt.items ? Array.from(dt.items) : [];
  const directories = [];
  async function walkEntry(entry, prefix) {
    const path = prefix ? prefix + "/" + entry.name : entry.name;
    if (entry.isFile) {
      const file = await new Promise((resolve, reject) => entry.file(resolve, reject));
      results.push({file, relpath: path});
    } else if (entry.isDirectory) {
      directories.push(path);
      const reader = entry.createReader();
      while (true) {
        const batch = await new Promise((resolve, reject) => reader.readEntries(resolve, reject));
        if (!batch.length) break;
        for (const child of batch) await walkEntry(child, path);
      }
    }
  }

  if (items.length && items[0].webkitGetAsEntry) {
    const roots = items.map(item => item.webkitGetAsEntry());
    for (const entry of roots) {
      if (entry) await walkEntry(entry, "");
    }
    return { entries: results, isFolder: directories.length > 0, directories };
  }

  for (const file of Array.from(dt.files || [])) {
    results.push({ file, relpath: file.webkitRelativePath || file.name });
  }
  return { entries: results, isFolder: false };
}

const pendingDrops = new Map();

async function dropDigest(bytes) {
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, "0")).join("");
}

function rememberDrop(key, id) {
  if (!key) return;
  if (id) pendingDrops.set(key, id);
  else pendingDrops.delete(key);
  try {
    if (id) localStorage.setItem(key, id);
    else localStorage.removeItem(key);
  } catch { /* Private browsing can restrict storage. */ }
}

async function discardDrop(key, id) {
  for (let attempt = 0; attempt < 4; attempt++) {
    const response = await fetch(`/api/uploads/${id}`, { method: "DELETE" });
    if (response.ok || response.status === 404) {
      rememberDrop(key, null);
      return;
    }
    if (response.status !== 409) break;
    await new Promise(resolve => setTimeout(resolve, 300 * (attempt + 1)));
  }
  throw new Error("Upload still in progress. Retry cancellation.");
}

async function bulkRequest(url, signal, payload) {
  const response = await fetch(url, {
    signal, cache: "no-store",
    ...(payload !== undefined ? {method: "POST", headers: {"Content-Type": "application/json"},
      body: JSON.stringify(payload)} : {}),
  });
  if (!response.ok) {
    const data = await response.json().catch(() => ({}));
    throw new Error(typeof data.detail === "string" ? data.detail : `Request failed (${response.status})`);
  }
  return response.json();
}

async function showBulkHistory() {
  const list = document.getElementById("bulkHistory");
  try {
    const rows = await bulkRequest("/api/bulk");
    list.replaceChildren();
    for (const row of rows) {
      const link = document.createElement("a");
      link.href = `/api/bulk/${row.id}/inventory`;
      link.textContent = `${row.root} · ${new Date(row.created_at).toLocaleString()} · ${row.completed}/${row.count} batches · Download inventory (JSON)`;
      link.download = "";
      list.append(link);
    }
    if (!rows.length) list.textContent = "Your folder inventories will appear here.";
  } catch { list.textContent = "Could not load inventories. Reopen Bulk Folder to refresh."; }
}

async function chooseCompleteFolder() {
  try {
    const root = await window.showDirectoryPicker();
    const entries = [], directories = [];
    async function visit(dir, path) {
      directories.push(path);
      for await (const handle of dir.values()) {
        const child = path + "/" + handle.name;
        if (handle.kind === "directory") await visit(handle, child);
        else entries.push({file: await handle.getFile(), relpath: child});
      }
    }
    await visit(root, root.name);
    setSelectedDropFiles(entries, true, directories);
    if (!entries.length) showToast("Choose a folder containing files.", "info");
  } catch (err) {
    if (err.name !== "AbortError") showToast(err.message, "error");
  }
}

async function startBulkUpload(entries, metadata) {
  if (!window.crypto?.subtle) return showToast("Use HTTPS to verify resumable uploads.", "error");
  if (!state.dropIsFolder) return showToast("Choose one folder for bulk upload.", "error");
  const controller = new AbortController();
  const { signal } = controller;
  const files = new Map(entries.map(e => [e.relpath, e]));
  const total = metadata.total_bytes;
  const panel = document.getElementById("bulkOptions");
  state.uploadAbort = controller;
  state.interruptedDrop = null;
  els.startUploadBtn.disabled = true;
  els.dropProgressWrap.hidden = els.cancelUploadBtn.hidden = false;
  els.cancelUploadBtn.textContent = "Pause PC transfer";
  els.dropProgressBar.style.width = "0%";
  els.dropProgressSpeed.textContent = "";
  els.dropProgressText.textContent = "Saving folder inventory…";
  const controls = [els.dropZone, els.dropModeSeg, els.dropArchiveOptions, els.clearUploadSelectionBtn,
                    panel.querySelector("button")];
  for (const el of controls) el.inert = true;
  let finished = false;
  try {
    const plan = await bulkRequest("/api/bulk", signal, {
      directories: state.dropDirectories,
      files: entries.map(({file, relpath}) => ({path: relpath, size: file.size, modified: file.lastModified})),
      creator_name: metadata.creator_name, all_tags: metadata.all_tags, caption: metadata.caption,
    });
    showBulkHistory();
    const started = performance.now();
    let sent = 0;
    while (true) {
      signal.throwIfAborted();
      const step = await bulkRequest(`/api/bulk/${plan.id}/next?overlap=true`, signal, {});
      if (step.complete) break;
      const label = `PC batch ${step.index + 1}/${plan.count}`;
      // The PC may be one batch ahead of the committed inventory count.
      const before = step.done + (step.previous?.bytes || 0);
      const render = (bytes, phase) => {
        const pct = total ? bytes * 100 / total : 100 * step.index / plan.count;
        const rate = sent * 1000 / Math.max(1, performance.now() - started);
        const eta = rate && bytes < total ? ` · PC ETA ~${Math.ceil((total - bytes) / rate)}s` : "";
        els.dropProgressBar.style.width = pct.toFixed(1) + "%";
        els.dropProgressText.textContent = `${label} · ${phase} · ${pct.toFixed(1)}% (${formatBytes(bytes)} / ${formatBytes(total)})${eta}`;
        els.dropProgressSpeed.textContent = rate ? `${(rate / 1024 ** 2).toFixed(2)} MB/s avg` : "";
      };
      const waitForJob = async (job, allowNext, message) => {
        while (job.status !== "completed") {
          signal.throwIfAborted();
          if (!["queued", "running", "paused_for_restart"].includes(job.status)) {
            throw new Error(`Job #${job.id} is ${job.status}. Resume or retry it in Live Queue, then resume this folder.`);
          }
          const stage = job.progress?.stage || job.status;
          if (allowNext && job.status === "running" && ["uploading", "uploaded_volume", "flood_wait"].includes(stage)) {
            // Ask the server to admit just the next PC transfer, subject to disk space.
            return;
          }
          render(before + step.bytes, `${message}Job #${job.id} · ${stage}`);
          await new Promise(resolve => setTimeout(resolve, allowNext ? 1000 : 2000));
          ({job} = await bulkRequest(`/api/jobs/${job.id}`, signal));
        }
      };
      let job = step.job;
      if (!job) {
        const batch = step.paths.map(path => files.get(path));
        let current = before + step.session.received_bytes;
        render(current, "Verifying saved files");
        await sendDropFiles(batch, step.session, step.upload_id, controller, delta => {
          sent += delta;
          current += delta;
          let phase = "Uploading from PC";
          if (step.previous) {
            const prior = state.jobs.find(j => j.id === step.previous.job.id) || step.previous.job;
            const stage = prior.status === "running" ? prior.progress?.stage : prior.status;
            phase += ` · Telegram batch ${step.index} · Job #${prior.id} ${stage || ""}`;
          }
          render(current, phase);
        });
        if (step.previous) {
          const prior = await bulkRequest(`/api/jobs/${step.previous.job.id}`, signal);
          await waitForJob(prior.job, false, "Saved on server · Waiting for Telegram ");
        }
        ({job} = await bulkRequest(`/api/uploads/${step.upload_id}/complete`, signal, {}));
      }
      await waitForJob(job, !step.wait_for_space && step.index + 1 < plan.count,
                       step.wait_for_space ? "Waiting for disk space · " : "");
    }
    finished = true;
    els.dropProgressBar.style.width = "100%";
    els.dropProgressText.textContent = `Archived all ${plan.count} batches · ${formatBytes(total)}`;
    showToast("Folder archived to Telegram.", "success");
    setSelectedDropFiles([], false);
    els.dropBundleName.value = "";
    els.dropFolderInput.value = "";
  } catch (err) {
    els.dropProgressText.textContent = (signal.aborted ? "PC transfer paused. Queued jobs continue." : err.message)
      + " Resume with the same folder.";
  } finally {
    for (const el of controls) el.inert = false;
    state.uploadAbort = null;
    els.cancelUploadBtn.hidden = true;
    els.cancelUploadBtn.textContent = "✕ Cancel Upload";
    els.startUploadBtn.disabled = !state.dropFiles.length;
    els.startUploadBtn.textContent = finished ? "⬆ Start Upload" : "↻ Resume Folder";
    showBulkHistory();
  }
}

async function sendDropFiles(entries, session, uploadId, controller, progress) {
    const chunkSize = session.chunk_size_bytes || 8 * 1024 * 1024;
    const offsets = session.offsets || {};
    for (const { file, relpath } of entries) {
      const saved = Object.hasOwn(offsets, relpath) ? offsets[relpath] : 0;
      if (saved > file.size) throw new Error("Saved file is larger than selection.");
      for (let i = 0; i < saved; i += chunkSize) {
        controller.signal.throwIfAborted();
        const block = await file.slice(i, Math.min(i + chunkSize, saved)).arrayBuffer();
        if (await dropDigest(block) !== session.hashes[relpath][i / chunkSize]) {
          throw new Error("Saved bytes differ. Reselect the original files or cancel the saved upload.");
        }
      }
    }
    for (const entry of entries) {
      const file = entry.file;
      const saved = Object.hasOwn(offsets, entry.relpath) ? offsets[entry.relpath] : 0;
      if (file.size === 0) {
        const r = await fetch(
          `/api/uploads/${uploadId}/chunk?relpath=${encodeURIComponent(entry.relpath)}&offset=0`,
          { method: "PUT", body: new Blob([]), signal: controller.signal }
        );
        if (!r.ok) {
          const eb = await r.json().catch(() => ({}));
          throw new Error(eb.detail || `Chunk failed (${r.status})`);
        }
        continue;
      }

      for (let offset = saved; offset < file.size; offset += chunkSize) {
        const slice = file.slice(offset, Math.min(file.size, offset + chunkSize));
        const r = await fetch(
          `/api/uploads/${uploadId}/chunk?relpath=${encodeURIComponent(entry.relpath)}&offset=${offset}`,
          { method: "PUT", body: slice, signal: controller.signal }
        );
        if (!r.ok) {
          const eb = await r.json().catch(() => ({}));
          throw new Error(eb.detail || `Chunk failed (${r.status})`);
        }
        progress(slice.size);
      }
    }
}

async function startChunkedUpload() {
  if (!state.dropFiles.length || state.uploadAbort) return;
  const entries = state.dropFiles.slice();
  const totalBytes = entries.reduce((s, e) => s + e.file.size, 0);
  const initPayload = {
    upload_mode: state.dropMode,
    total_bytes: totalBytes,
    file_count: state.dropFiles.length,
    bundle_name: els.dropBundleName.value.trim(),
    is_folder: state.dropIsFolder || state.dropFiles.length > 1,
    is_public: els.dropVisibility.value === "public",
    expiry_choice: els.dropExpiry.value,
    creator_name: els.dropCreator.value.trim(),
    all_tags: els.dropTags.value.trim(),
    caption: els.dropCaption.value.trim(),
  };

  if (state.dropMode === "bulk") return startBulkUpload(entries, initPayload);
  const controller = new AbortController();
  state.uploadAbort = controller;
  els.startUploadBtn.disabled = true;
  els.cancelUploadBtn.hidden = false;
  els.dropProgressWrap.hidden = false;
  els.dropProgressBar.style.width = "0%";
  els.dropProgressText.textContent = "Initializing upload...";

  let uploadId = null;
  let key = null;
  let interrupted = false;
  let finalized = false;
  try {
    let session = null;
    if (window.crypto?.subtle) {
      const identity = [initPayload, entries.map(e => [e.relpath, e.file.size]).sort()];
      key = "tg_archiver_drop_" + await dropDigest(new TextEncoder().encode(JSON.stringify(identity)));
      uploadId = pendingDrops.get(key);
      try { uploadId ||= localStorage.getItem(key); } catch {}
      if (uploadId && !/^[a-f0-9]{16}$/.test(uploadId)) uploadId = null;
    }
    if (uploadId) {
      els.dropProgressText.textContent = "Checking saved upload…";
      const response = await fetch(`/api/uploads/${uploadId}/status`, { cache: "no-store", signal: controller.signal });
      if (response.status === 404) {
        rememberDrop(key, null);
        uploadId = null;
        throw new Error("Upload session ended. Check the queue or Vault before starting again.");
      }
      session = await response.json();
      if (!response.ok) throw new Error(session.detail || "Cannot resume upload");
    } else {
      const response = await fetch("/api/uploads/init", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(initPayload),
        signal: controller.signal,
      });
      session = await response.json();
      if (!response.ok) throw new Error(session.detail || `HTTP ${response.status}`);
      uploadId = session.upload_id;
      rememberDrop(key, uploadId);
    }
    state.activeUploadId = uploadId;
    const initialBytes = session.received_bytes || 0;
    let uploadedBytes = initialBytes;
    const t0 = performance.now();
    await sendDropFiles(entries, session, uploadId, controller, delta => {
        uploadedBytes += delta;
        const elapsed = Math.max(0.1, (performance.now() - t0) / 1000);
        const speedMb = (uploadedBytes - initialBytes) / (1024 * 1024) / elapsed;
        const pct = totalBytes > 0 ? Math.min(100, (uploadedBytes / totalBytes) * 100) : 100;
        const etaSec = speedMb > 0 ? Math.max(0, (totalBytes - uploadedBytes) / (1024 * 1024) / speedMb) : 0;

        els.dropProgressBar.style.width = `${pct.toFixed(1)}%`;
        els.dropProgressText.textContent = `Uploading ${pct.toFixed(1)}% (${formatBytes(uploadedBytes)} / ${formatBytes(totalBytes)}) · ETA ${Math.ceil(etaSec)}s`;
        els.dropProgressSpeed.textContent = `${speedMb.toFixed(2)} MB/s`;
    });
    els.dropProgressText.textContent = "Finalizing...";
    const compResp = await fetch(`/api/uploads/${uploadId}/complete`, {
      method: "POST",
      signal: controller.signal,
    });
    const compData = await compResp.json();
    if (!compResp.ok) throw new Error(compData.detail || `Complete failed (${compResp.status})`);

    finalized = true;
    rememberDrop(key, null);
    state.activeUploadId = null;
    setSelectedDropFiles([], false);
    els.dropBundleName.value = "";
    els.dropProgressWrap.hidden = true;

    if (compData.mode === "host") {
      showToast(`Stored '${compData.item.original_filename}' (${compData.item.short_id}) in Media Vault!`, "success");
      await Promise.all([loadHostedMedia(), loadSystemStatus()]);
    } else {
      showToast(`Queued upload job #${compData.job.id} (${compData.mode})!`, "success");
      await loadJobs();
      switchTab("jobs");
    }
  } catch (err) {
    if (finalized) {
      showToast("Upload completed. Refresh to see the result.", "info");
    } else if (err.name === "AbortError") {
      try {
        if (uploadId) await discardDrop(key, uploadId);
        showToast("Upload cancelled.", "info");
      } catch (error) {
        interrupted = true;
        showToast(error.message, "error");
      }
    } else {
      interrupted = Boolean(uploadId && key);
      showToast(`Upload failed: ${err.message}`, "error");
    }
  } finally {
    state.uploadAbort = null;
    state.activeUploadId = null;
    state.interruptedDrop = interrupted ? {key, uploadId} : null;
    els.cancelUploadBtn.hidden = !interrupted;
    els.startUploadBtn.textContent = interrupted ? "↻ Resume Upload" : "⬆ Start Upload";
    if (interrupted) els.dropProgressText.textContent = "Upload saved. Resume with the same files and settings.";
    els.startUploadBtn.disabled = state.dropFiles.length === 0;
  }
}

async function loadHostedMedia() {
  const q = els.vaultSearchInput?.value?.trim() || "";
  const resp = await fetch(`/api/hosted?q=${encodeURIComponent(q)}`);
  if (!resp.ok) return;
  const data = await resp.json();
  state.hostedItems = data.items || [];

  const pct = data.max_bytes > 0 ? Math.min(100, (data.usage_bytes / data.max_bytes) * 100) : 0;
  els.vaultQuotaText.textContent = `${formatBytes(data.usage_bytes || 0)} / ${data.max_gb} GB`;
  els.vaultQuotaBar.style.width = `${pct.toFixed(1)}%`;
  renderNavTabs();
  renderVaultList(data.items || [], data.discord_embed_max_mb || 80);
}

function renderVaultList(items, embedMaxMb) {
  els.vaultListContainer.innerHTML = "";
  if (!items.length) {
    const empty = document.createElement("div");
    empty.className = "empty-state";
    empty.textContent = "No hosted files stored yet. Drop files on the left to share or cross-download!";
    els.vaultListContainer.appendChild(empty);
    return;
  }

  for (const item of items) {
    const card = document.createElement("div");
    card.className = "vault-card";

    const isImg = !item.is_bundle && (item.mime_type || "").startsWith("image/");
    const isVid = !item.is_bundle && (item.mime_type || "").startsWith("video/");

    const header = document.createElement("div");
    header.className = "card-header";
    header.innerHTML = `
      <div class="card-title-row">
        <strong>${escapeHtml(item.original_filename)}</strong>
        <span class="refcode-badge">${escapeHtml(item.short_id)}</span>
        <span class="badge ${item.is_public ? "ok" : "warn"}">${item.is_public ? "🌍 Public" : "🔒 Private"}</span>
        ${item.is_bundle ? `<span class="badge batch">📂 ${item.file_count} files</span>` : ""}
      </div>
      <div class="meta-badges">
        <span class="badge">${formatBytes(item.size_bytes)}</span>
        ${item.width && item.height ? `<span class="badge">${item.width}×${item.height}</span>` : ""}
      </div>
    `;
    card.appendChild(header);

    const previewRow = document.createElement("div");
    previewRow.className = "vault-preview";
    if (isImg) {
      const img = document.createElement("img");
      img.className = "vault-thumb";
      img.src = item.dashboard_raw_url;
      img.alt = item.original_filename;
      img.loading = "lazy";
      previewRow.appendChild(img);
    } else if (isVid) {
      const vid = document.createElement("video");
      vid.className = "vault-video";
      vid.controls = true;
      vid.preload = "metadata";
      vid.src = item.dashboard_raw_url;
      previewRow.appendChild(vid);
    }

    const metaCol = document.createElement("div");
    metaCol.style.flex = "1";
    metaCol.innerHTML = `
      <div class="subtitle">Type: ${escapeHtml(item.mime_type)} · Created: ${escapeHtml((item.created_at || "").slice(0, 19).replace("T", " "))}</div>
      <div class="subtitle">Expires: ${item.expires_at ? escapeHtml(item.expires_at.slice(0, 19).replace("T", " ") + " UTC") : "Never"}</div>
    `;
    if (item.embed_status === "pending") {
      const note = document.createElement("div");
      note.className = "badge batch";
      note.style.marginTop = "4px";
      note.style.whiteSpace = "normal";
      note.textContent = "⏳ Encoding Discord-compatible preview in background... (original stays intact for Download)";
      metaCol.appendChild(note);
    } else if (item.embed_status === "ready" && item.embed_size_bytes) {
      const note = document.createElement("div");
      note.className = "badge ok";
      note.style.marginTop = "4px";
      note.style.whiteSpace = "normal";
      note.textContent = `🎬 Discord embed preview ready (${formatBytes(item.embed_size_bytes)})`;
      metaCol.appendChild(note);
    } else if (item.exceeds_discord_embed) {
      const note = document.createElement("div");
      note.className = "badge warn";
      note.style.marginTop = "4px";
      note.style.whiteSpace = "normal";
      note.textContent = `Exceeds ${embedMaxMb} MB inline Discord embed limit — Discord link renders preview/download card.`;
      metaCol.appendChild(note);
    }
    if (item.telegram_web_link) {
      const tgBadge = document.createElement("a");
      tgBadge.className = "btn btn-xs btn-primary";
      tgBadge.style.marginTop = "6px";
      tgBadge.href = item.telegram_web_link;
      tgBadge.target = "_blank";
      tgBadge.rel = "noopener noreferrer";
      tgBadge.textContent = `✈ Archived (Batch #${String(item.archived_batch_num || 0).padStart(4, "0")})`;
      metaCol.appendChild(tgBadge);
    }
    previewRow.appendChild(metaCol);
    card.appendChild(previewRow);

    // Controls row
    const actions = document.createElement("div");
    actions.className = "header-actions";

    const dlLink = document.createElement("a");
    dlLink.className = "btn btn-xs btn-primary";
    dlLink.href = item.dashboard_download_url;
    dlLink.textContent = item.is_bundle ? "⬇ Download .zip" : "⬇ Download";
    actions.appendChild(dlLink);

    const togglePub = document.createElement("button");
    togglePub.type = "button";
    togglePub.className = "btn btn-xs";
    togglePub.textContent = item.is_public ? "🔒 Make Private" : "🌍 Make Public";
    togglePub.addEventListener("click", async () => {
      await fetch(`/api/hosted/${item.short_id}`, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ is_public: !item.is_public }),
      });
      loadHostedMedia();
    });
    actions.appendChild(togglePub);

    if (item.is_public) {
      const copyDiscord = document.createElement("button");
      copyDiscord.type = "button";
      copyDiscord.className = "btn btn-xs";
      copyDiscord.textContent = "💬 Copy Discord Link";
      copyDiscord.addEventListener("click", () => copyText(item.share_url, "Copied Discord embed link!"));

      const copyDl = document.createElement("button");
      copyDl.type = "button";
      copyDl.className = "btn btn-xs";
      copyDl.textContent = "🔗 Copy Direct Download";
      copyDl.addEventListener("click", () => copyText(item.public_download_url, "Copied public download link!"));
      actions.append(copyDiscord, copyDl);
    } else {
      const mkPubCopy = document.createElement("button");
      mkPubCopy.type = "button";
      mkPubCopy.className = "btn btn-xs";
      mkPubCopy.textContent = "🌍 Make Public & Copy Link";
      mkPubCopy.addEventListener("click", async () => {
        const r = await fetch(`/api/hosted/${item.short_id}`, {
          method: "PATCH",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ is_public: true }),
        });
        if (r.ok) {
          const d = await r.json();
          await copyText(d.item.share_url, "Made public & copied Discord link!");
          loadHostedMedia();
        }
      });
      actions.appendChild(mkPubCopy);
    }

    const expSel = document.createElement("select");
    expSel.style.background = "var(--surface-2)";
    expSel.style.color = "var(--text)";
    expSel.style.border = "1px solid var(--border)";
    expSel.style.borderRadius = "5px";
    expSel.style.fontSize = "0.75rem";
    expSel.style.padding = "3px 6px";
    for (const [val, lbl] of [["", "Expiry..."], ["24h", "24h"], ["7d", "7 days"], ["14d", "14 days"], ["never", "Never"]]) {
      const o = document.createElement("option");
      o.value = val;
      o.textContent = lbl;
      expSel.appendChild(o);
    }
    expSel.addEventListener("change", async () => {
      if (!expSel.value) return;
      await fetch(`/api/hosted/${item.short_id}`, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ expiry_choice: expSel.value }),
      });
      showToast(`Updated expiry for ${item.short_id}`, "success");
      loadHostedMedia();
    });
    actions.appendChild(expSel);

    const archiveToggleBtn = document.createElement("button");
    archiveToggleBtn.type = "button";
    archiveToggleBtn.className = "btn btn-xs btn-secondary";
    archiveToggleBtn.textContent = "📦 Send to Telegram";
    actions.appendChild(archiveToggleBtn);

    const delBtn = document.createElement("button");
    delBtn.type = "button";
    delBtn.className = "btn btn-xs btn-danger";
    delBtn.textContent = "🗑 Delete";
    delBtn.addEventListener("click", async () => {
      if (!window.confirm(`Permanently delete hosted item "${item.original_filename}" (${item.short_id})?`)) return;
      await fetch(`/api/hosted/${item.short_id}`, { method: "DELETE" });
      showToast(`Deleted ${item.original_filename}`, "info");
      await Promise.all([loadHostedMedia(), loadSystemStatus()]);
    });
    actions.appendChild(delBtn);

    card.appendChild(actions);

    // Inline Send to Telegram Archive form
    const inlineArch = document.createElement("form");
    inlineArch.className = "vault-inline-archive";
    inlineArch.hidden = true;
    inlineArch.innerHTML = `
      <div class="params-grid">
        <label class="field"><span>Creator Name (Optional)</span><input type="text" name="creator" placeholder="#Creator" /></label>
        <label class="field"><span>Tags (Optional)</span><input type="text" name="tags" placeholder="#photography #photo" /></label>
        <label class="field full-span"><span>Caption (Optional)</span><input type="text" name="caption" value="${escapeHtml(item.original_filename)}" /></label>
        <label class="field field-checkbox full-span" style="padding-top:4px;">
          <input type="checkbox" name="delete_local" />
          <span>Delete local hosted copy after Telegram upload succeeds</span>
        </label>
      </div>
      <div class="header-actions" style="margin-top:8px;">
        <button type="submit" class="btn btn-xs btn-primary">✈ Queue Telegram Archive</button>
        <button type="button" class="btn btn-xs btn-ghost cancel-inline">Cancel</button>
      </div>
    `;
    archiveToggleBtn.addEventListener("click", () => {
      inlineArch.hidden = !inlineArch.hidden;
    });
    inlineArch.querySelector(".cancel-inline").addEventListener("click", () => {
      inlineArch.hidden = true;
    });
    inlineArch.addEventListener("submit", async (e) => {
      e.preventDefault();
      const resp = await fetch(`/api/hosted/${item.short_id}/archive`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          destination: "telegram",
          creator_name: inlineArch.creator.value.trim(),
          all_tags: inlineArch.tags.value.trim(),
          caption: inlineArch.caption.value.trim(),
          delete_local_after: inlineArch.delete_local.checked,
        }),
      });
      const data = await resp.json();
      if (!resp.ok) {
        showToast(data.detail || "Failed to queue archive", "error");
        return;
      }
      inlineArch.hidden = true;
      showToast(`Queued Telegram archive Job #${data.job.id}!`, "success");
      await loadJobs();
      switchTab("jobs");
    });
    card.appendChild(inlineArch);

    els.vaultListContainer.appendChild(card);
  }
}

// ---------- AI Scraper Engine, Settings & Recipes (Phase 4) ----------

let cachedAiSettings = null;

function populateAiSiteContext() {
  if (!els.aiSiteContextSelect) return;
  const cur = els.aiSiteContextSelect.value || "auto";
  els.aiSiteContextSelect.innerHTML = '<option value="auto">Auto-detect by Domain</option>';
  for (const p of state.providers) {
    if (p.site_key === "telegram") continue;
    const opt = document.createElement("option");
    opt.value = p.site_key;
    opt.textContent = `${p.icon || "🌐"} ${p.display_name}`;
    els.aiSiteContextSelect.appendChild(opt);
  }
  els.aiSiteContextSelect.value = cur;
}

async function openAiSettingsModal() {
  const resp = await fetch("/api/ai/settings");
  if (!resp.ok) {
    showToast("Could not load AI settings", "error");
    return;
  }
  const data = await resp.json();
  cachedAiSettings = data;
  els.aiProviderSelect.value = data.provider || "gemini";
  syncAiModalFieldsForProvider();
  els.aiOllamaUrlInput.value = data.ollama_base_url || "http://127.0.0.1:11434";
  els.aiVisionToggle.checked = Boolean(data.vision_enabled);
  els.aiSettingsModal.hidden = false;
}

function syncAiModalFieldsForProvider() {
  const p = els.aiProviderSelect.value;
  if (els.aiOllamaUrlField) els.aiOllamaUrlField.hidden = p !== "ollama";
  if (els.aiApiKeyField) els.aiApiKeyField.hidden = p === "ollama";
  if (els.aiTestResultBox) {
    els.aiTestResultBox.hidden = true;
    els.aiTestResultBox.textContent = "";
  }
  if (!cachedAiSettings) return;
  els.aiModelInput.value = (cachedAiSettings.models && cachedAiSettings.models[p]) || "";
  els.aiApiKeyInput.value = "";
  const hasKey = cachedAiSettings.has_keys && cachedAiSettings.has_keys[p];
  els.aiApiKeyInput.placeholder = p === "ollama"
    ? "Not required for local Ollama"
    : hasKey
    ? "•••••••• (configured — enter new key to replace)"
    : "Paste API key...";
}

async function loadDomainRecipes() {
  const resp = await fetch("/api/ai/recipes");
  if (!resp.ok) return;
  const data = await resp.json();
  const recipes = data.recipes || [];
  els.recipesListContainer.innerHTML = "";
  if (!recipes.length) {
    const empty = document.createElement("div");
    empty.className = "empty-state";
    empty.textContent = "No saved domain recipes yet. Analyze a URL and click 'Save Extraction Rule for This Domain'.";
    els.recipesListContainer.appendChild(empty);
    return;
  }
  for (const r of recipes) {
    const card = document.createElement("div");
    card.className = "vault-card";
    const rec = r.recipe || {};
    card.innerHTML = `
      <div class="card-header">
        <strong>🌐 ${escapeHtml(r.domain)}</strong>
        <button type="button" class="btn btn-xs btn-danger">🗑 Delete</button>
      </div>
      <div class="subtitle">media: <code>${escapeHtml(rec.media_selector || "")}</code> · title: <code>${escapeHtml(rec.title_selector || "")}</code></div>
      ${rec.url_regex ? `<div class="subtitle">regex: <code>${escapeHtml(rec.url_regex)}</code></div>` : ""}
    `;
    card.querySelector("button").addEventListener("click", async () => {
      if (!window.confirm(`Delete saved domain recipe for "${r.domain}"?`)) return;
      await fetch(`/api/ai/recipes/${encodeURIComponent(r.domain)}`, { method: "DELETE" });
      showToast(`Deleted recipe for ${r.domain}`, "info");
      loadDomainRecipes();
    });
    els.recipesListContainer.appendChild(card);
  }
}

function renderAiPreviewResults(results) {
  els.aiPreviewContainer.innerHTML = "";
  if (!results.length) {
    els.aiPreviewContainer.innerHTML = '<div class="empty-state">No results returned.</div>';
    return;
  }
  for (const res of results) {
    if (res.direct_provider === "mega") {
      const card = document.createElement("div");
      card.className = "vault-card";
      card.style.marginBottom = "12px";
      card.innerHTML = `
        <div class="card-header">
          <div class="card-title-row">
            <strong>☁️ ${escapeHtml(res.domain || "mega.nz")}</strong>
            <span class="badge ok">Built-in MEGA Downloader</span>
          </div>
        </div>
        <div class="subtitle" style="margin:6px 0 10px; word-break:break-all;">${escapeHtml(res.normalized_url || res.url)}</div>
        <div class="params-grid" style="margin-bottom:8px;">
          <label class="field"><span>Creator Tag (Optional)</span><input type="text" class="mega-ai-creator_tag" placeholder="#CreatorName" /></label>
          <label class="field"><span>Tags (Optional)</span><input type="text" class="mega-ai-tags" value="${escapeHtml((res.tags || []).join(" "))}" /></label>
          <label class="field full-span"><span>Set Title (Optional)</span><input type="text" class="mega-ai-title" value="${escapeHtml(res.set_title || "")}" /></label>
        </div>
      `;
      const megaActions = document.createElement("div");
      megaActions.className = "header-actions";
      const queueMega = async (dest) => {
        const resp = await fetch("/api/jobs", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            site_key: "mega",
            mode: "standard",
            destination: dest,
            params: {
              urls: res.normalized_url || res.url,
              creator_override: card.querySelector(".mega-ai-creator_tag").value.trim(),
              tags: card.querySelector(".mega-ai-tags").value.trim(),
              set_title: card.querySelector(".mega-ai-title").value.trim(),
            },
          }),
        });
        const data = await resp.json();
        if (!resp.ok) {
          showToast(data.detail || "Failed to queue MEGA download", "error");
          return;
        }
        showToast(`Queued MEGA Job #${data.job.id} (${dest})!`, "success");
        await loadJobs();
        switchTab("jobs");
      };
      const btnMegaTg = document.createElement("button");
      btnMegaTg.type = "button";
      btnMegaTg.className = "btn btn-xs btn-primary";
      btnMegaTg.textContent = "📦 Download via MEGA → Telegram";
      btnMegaTg.addEventListener("click", () => queueMega("telegram"));
      const btnMegaLocal = document.createElement("button");
      btnMegaLocal.type = "button";
      btnMegaLocal.className = "btn btn-xs btn-secondary";
      btnMegaLocal.textContent = "💾 Download via MEGA → Local";
      btnMegaLocal.addEventListener("click", () => queueMega("local"));
      megaActions.append(btnMegaTg, btnMegaLocal);
      card.appendChild(megaActions);
      els.aiPreviewContainer.appendChild(card);
      continue;
    }

    const card = document.createElement("div");
    card.className = "vault-card";
    card.style.marginBottom = "12px";

    const items = res.media_items || [];
    const diag = res.diagnostics || {};
    const stepTrace = Array.isArray(res.step_trace) ? res.step_trace : [];
    const extLinks = Array.isArray(res.external_links) ? res.external_links : [];
    const pagesVisited = Number(res.pages_visited || diag.pages_visited || 1);
    const modeBadgeClass = res.used_recipe ? "ok" : res.fallback_mode ? "warn" : "batch";
    const modeBadgeText = res.used_recipe
      ? "⚡ Saved Domain Recipe"
      : res.fallback_mode
      ? "🛡 Deterministic Fallback"
      : "✨ AI Parsed";
    const header = document.createElement("div");
    header.className = "card-header";
    header.innerHTML = `
      <div class="card-title-row">
        <strong>${escapeHtml(res.domain)}</strong>
        <span class="badge ${modeBadgeClass}">${modeBadgeText}</span>
        <span class="badge">Fetch: ${escapeHtml(res.fetch_method)}</span>
        <span class="badge">${pagesVisited} page(s)</span>
        <span class="badge">${items.length} item(s)</span>
      </div>
    `;
    if (res.domain_recipe && items.length > 0) {
      const ruleWrap = document.createElement("span");
      ruleWrap.className = "field-label-row";
      const saveRuleBtn = document.createElement("button");
      saveRuleBtn.type = "button";
      saveRuleBtn.className = "btn btn-xs btn-secondary";
      saveRuleBtn.textContent = "💾 Save Extraction Rule for This Domain";
      saveRuleBtn.addEventListener("click", async () => {
        const r = await fetch("/api/ai/recipes", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            domain: res.domain,
            recipe: res.domain_recipe,
            item_count: items.length,
          }),
        });
        const rData = await r.json().catch(() => ({}));
        if (r.ok) {
          showToast(`Saved shortcut for ${res.domain}!`, "success");
          loadDomainRecipes();
        } else {
          showToast(rData.detail || "Could not save rule.", "error");
        }
      });
      ruleWrap.append(
        saveRuleBtn,
        createHelpTip(
          "Remembers how this website is laid out so future links from the same site download for free without using AI credits.",
          "Save Site Shortcut"
        )
      );
      header.appendChild(ruleWrap);
    }
    card.appendChild(header);

    if (res.fallback_mode) {
      const fbBanner = document.createElement("div");
      fbBanner.className = "inline-alert warn";
      fbBanner.style.marginTop = "8px";
      const reasonTxt = res.fallback_reason ? ` (${res.fallback_reason})` : "";
      fbBanner.textContent = `Deterministic / heuristic mode ran and kept all harvested media${reasonTxt}.`;
      card.appendChild(fbBanner);
    }

    if (stepTrace.length) {
      const traceDrawer = document.createElement("details");
      traceDrawer.className = "ai-trace-drawer";
      traceDrawer.open = !items.length || stepTrace.length <= 5;
      const sum = document.createElement("summary");
      sum.textContent = `Step Trace (${stepTrace.length})`;
      traceDrawer.appendChild(sum);
      const list = document.createElement("ol");
      list.className = "ai-trace-list";
      for (const line of stepTrace) {
        const li = document.createElement("li");
        li.textContent = line;
        list.appendChild(li);
      }
      traceDrawer.appendChild(list);
      card.appendChild(traceDrawer);
    }

    if (extLinks.length) {
      const extBox = document.createElement("div");
      extBox.className = "ai-ext-links";
      const lbl = document.createElement("div");
      lbl.className = "subtitle";
      lbl.textContent = `External download link(s) spotted (${extLinks.length}):`;
      extBox.appendChild(lbl);
      const ul = document.createElement("ul");
      for (const linkUrl of extLinks.slice(0, 12)) {
        const li = document.createElement("li");
        const a = document.createElement("a");
        a.href = linkUrl;
        a.target = "_blank";
        a.rel = "noopener noreferrer";
        a.textContent = linkUrl;
        li.appendChild(a);
        ul.appendChild(li);
      }
      extBox.appendChild(ul);
      card.appendChild(extBox);
    }

    const metaGrid = document.createElement("div");
    metaGrid.className = "params-grid";
    metaGrid.innerHTML = `
      <label class="field"><span>Creator Name</span><input type="text" class="ai-creator_tag" value="${escapeHtml(res.creator_name || "")}" placeholder="#Creator" /></label>
      <label class="field"><span>Tags</span><input type="text" class="ai-tags" value="${escapeHtml((res.tags || []).join(" "))}" placeholder="#tag1 #tag2" /></label>
      <label class="field full-span"><span>Set Title / Caption</span><input type="text" class="ai-title" value="${escapeHtml(res.set_title || "")}" /></label>
    `;
    card.appendChild(metaGrid);

    const selBar = document.createElement("div");
    selBar.className = "header-actions";
    selBar.style.marginTop = "8px";
    const selAllBtn = document.createElement("button");
    selAllBtn.type = "button";
    selAllBtn.className = "btn btn-xs";
    selAllBtn.textContent = "Select All";
    const deselAllBtn = document.createElement("button");
    deselAllBtn.type = "button";
    deselAllBtn.className = "btn btn-xs";
    deselAllBtn.textContent = "Deselect All";
    const countBadge = document.createElement("span");
    countBadge.className = "badge ok";
    selBar.append(selAllBtn, deselAllBtn, countBadge);
    card.appendChild(selBar);

    const mediaGrid = document.createElement("div");
    mediaGrid.className = "ai-media-grid";
    const checkboxes = [];

    const updateSelectedCounter = () => {
      const count = checkboxes.filter((c) => c.checked).length;
      countBadge.textContent = `Selected ${count} / ${checkboxes.length}`;
    };

    if (!items.length) {
      const noMedia = document.createElement("div");
      noMedia.className = "inline-alert info";
      const parts = [
        `HTTP ${diag.http_status ?? "?"}`,
        `fetch=${diag.fetch_method || res.fetch_method || "?"}`,
        `raw img=${diag.raw_imgs ?? 0} video=${diag.raw_videos ?? 0} a=${diag.raw_links ?? 0}`,
        `json=${diag.json_urls ?? 0} net=${diag.network_urls ?? 0}`,
        `filtered=${diag.filtered_noise ?? 0} kept=${diag.kept ?? 0}`,
      ];
      if (diag.captcha_detected) parts.push("CAPTCHA detected");
      if (diag.ai_error) parts.push(`AI=${diag.ai_error}`);
      noMedia.innerHTML =
        `<div>No downloadable images or videos were found. Try switching <strong>Fetch Strategy</strong> to <strong>Full Browser</strong>, using <strong>Explore Site</strong>, or updating site cookies.</div>` +
        `<div class="ai-diagnostics-bar"><strong>Diagnostics:</strong> ${escapeHtml(parts.join(" · "))}</div>`;
      card.appendChild(noMedia);
    } else {
      for (const item of items) {
        const cell = document.createElement("label");
        cell.className = "ai-media-item";
        const cb = document.createElement("input");
        cb.type = "checkbox";
        cb.checked = true;
        cb.value = item.url;
        cb.addEventListener("change", updateSelectedCounter);
        checkboxes.push(cb);

        const topRow = document.createElement("div");
        topRow.style.display = "flex";
        topRow.style.justifyContent = "space-between";
        topRow.style.alignItems = "center";
        topRow.appendChild(cb);
        const tBadge = document.createElement("span");
        tBadge.className = "badge";
        tBadge.textContent = item.media_type;
        topRow.appendChild(tBadge);
        cell.appendChild(topRow);

        if (item.media_type === "image") {
          const img = document.createElement("img");
          img.className = "ai-media-thumb";
          img.src = item.url;
          img.loading = "lazy";
          img.referrerPolicy = "no-referrer";
          img.alt = item.filename_hint || "preview";
          cell.appendChild(img);
        }
        const urlSpan = document.createElement("span");
        urlSpan.style.wordBreak = "break-all";
        urlSpan.style.color = "var(--text-muted)";
        urlSpan.textContent = item.url.slice(-55);
        cell.appendChild(urlSpan);
        mediaGrid.appendChild(cell);
      }
      card.appendChild(mediaGrid);
    }
    updateSelectedCounter();

    selAllBtn.addEventListener("click", () => {
      checkboxes.forEach((c) => (c.checked = true));
      updateSelectedCounter();
    });
    deselAllBtn.addEventListener("click", () => {
      checkboxes.forEach((c) => (c.checked = false));
      updateSelectedCounter();
    });

    const dlActions = document.createElement("div");
    dlActions.className = "header-actions";
    dlActions.style.marginTop = "10px";

    const triggerDownload = async (dest) => {
      const selected = checkboxes.filter((c) => c.checked).map((c) => c.value);
      if (!selected.length) {
        showToast("Select at least one media item.", "error");
        return;
      }
      const resp = await fetch("/api/ai/download", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          site_key: els.aiSiteContextSelect.value || "ai_importer",
          destination: dest,
          source_url: res.url,
          referer: res.referer || res.url,
          user_agent: res.user_agent || "",
          creator_name: card.querySelector(".ai-creator_tag").value.trim(),
          all_tags: card.querySelector(".ai-tags").value.trim(),
          set_title: card.querySelector(".ai-title").value.trim(),
          selected_urls: selected,
        }),
      });
      const data = await resp.json();
      if (!resp.ok) {
        showToast(data.detail || "AI download failed", "error");
        return;
      }
      if (data.mode === "host") {
        showToast(`Saved to Hosted Vault (${data.item.short_id})!`, "success");
        await loadHostedMedia();
        switchTab("drop");
      } else {
        showToast(`Queued AI download Job #${data.job.id} (${dest})!`, "success");
        await loadJobs();
        switchTab("jobs");
      }
    };

    const btnTg = document.createElement("button");
    btnTg.type = "button";
    btnTg.className = "btn btn-xs btn-primary";
    btnTg.textContent = "📦 Download & Send to Telegram";
    btnTg.disabled = !items.length;
    btnTg.addEventListener("click", () => triggerDownload("telegram"));

    const btnLocal = document.createElement("button");
    btnLocal.type = "button";
    btnLocal.className = "btn btn-xs btn-secondary";
    btnLocal.textContent = "💾 Download Locally";
    btnLocal.disabled = !items.length;
    btnLocal.addEventListener("click", () => triggerDownload("local"));

    const btnHost = document.createElement("button");
    btnHost.type = "button";
    btnHost.className = "btn btn-xs";
    btnHost.textContent = "🌐 Save to Hosted Vault";
    btnHost.disabled = !items.length;
    btnHost.addEventListener("click", () => triggerDownload("host"));

    dlActions.append(btnTg, btnLocal, btnHost);
    card.appendChild(dlActions);
    els.aiPreviewContainer.appendChild(card);
  }
}

// ---------- Header Actions & Modal ----------

async function runBackfill(dryRun) {
  const btn = dryRun ? els.backfillDryBtn : els.backfillLiveBtn;
  btn.disabled = true;
  try {
    const resp = await fetch("/api/backfill-links", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ dry_run: dryRun }),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    const mode = data.dry_run ? "Dry-Run" : "Live Sync";
    showToast(
      `${mode}: scanned ${data.messages_scanned} msgs, matched ${data.matched_volumes}, ${
        data.dry_run ? "would update" : "updated"
      } ${data.updated_volumes} volume(s).`,
      "success"
    );
    if (!dryRun) await Promise.all([loadSystemStatus(), loadSets()]);
  } catch (err) {
    showToast(`Backfill error: ${err.message}`, "error");
  } finally {
    btn.disabled = false;
  }
}

async function runThumbBackfill() {
  if (!els.backfillThumbsBtn) return;
  els.backfillThumbsBtn.disabled = true;
  try {
    const resp = await fetch("/api/backfill-thumbs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ force: false }),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    showToast(
      `Queued Thumbnail Backfill Job #${data.job.id} — check Live Job Queue for progress.`,
      "success"
    );
    await loadJobs();
  } catch (err) {
    showToast(`Thumbnail backfill failed: ${err.message}`, "error");
  } finally {
    els.backfillThumbsBtn.disabled = false;
  }
}

function renderMirrorCoverage(data) {
  if (!data) return;
  const mirrored = Number(data.mirrored_volumes ?? data.volumes_mirrored ?? 0);
  const eligible = Number(data.mirror_eligible_volumes ?? data.volumes_linked ?? 0);
  const enabled = Boolean(data.enabled ?? data.mirror_backup_enabled);
  const title = data.channel_title || data.mirror_channel_title || data.channel_id || data.mirror_backup_channel_id || "";
  if (els.mirrorCoverageMenuMeta) {
    const statusTxt = enabled ? (title ? `Active: ${title}` : "Enabled") : "Off";
    els.mirrorCoverageMenuMeta.textContent = `Mirrored: ${mirrored} / ${eligible} volumes · ${statusTxt}`;
  }
  if (els.mirrorCoverageReadout) {
    const targetTxt = title ? ` → ${title}` : "";
    els.mirrorCoverageReadout.textContent = `Mirrored: ${mirrored} / ${eligible} volumes${targetTxt}`;
    els.mirrorCoverageReadout.className = `badge ${enabled ? "ok" : ""}`;
  }
}

function setMirrorTestResult(kind, text) {
  if (!els.mirrorTestResultBox) return;
  if (!text) {
    els.mirrorTestResultBox.hidden = true;
    els.mirrorTestResultBox.textContent = "";
    els.mirrorTestResultBox.className = "badge";
    return;
  }
  els.mirrorTestResultBox.hidden = false;
  els.mirrorTestResultBox.className = `badge ${kind || ""}`.trim();
  els.mirrorTestResultBox.textContent = text;
}

function closeMirrorModal() {
  if (els.mirrorSettingsModal) els.mirrorSettingsModal.hidden = true;
}

async function openMirrorSettingsModal() {
  setMirrorTestResult("", "");
  try {
    const resp = await fetch("/api/mirror/settings");
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const data = await resp.json();
    if (els.mirrorEnabledToggle) els.mirrorEnabledToggle.checked = Boolean(data.enabled);
    if (els.mirrorChannelIdInput) els.mirrorChannelIdInput.value = data.channel_id || "";
    renderMirrorCoverage(data);
    if (els.mirrorSettingsModal) els.mirrorSettingsModal.hidden = false;
  } catch (err) {
    showToast(`Failed to load mirror settings: ${err.message}`, "error");
  }
}

async function saveAndTestMirrorSettings(e) {
  e.preventDefault();
  if (!els.saveTestMirrorBtn) return;
  const enabled = Boolean(els.mirrorEnabledToggle?.checked);
  const channelId = String(els.mirrorChannelIdInput?.value || "").trim();
  els.saveTestMirrorBtn.disabled = true;
  setMirrorTestResult("", "Saving settings...");
  try {
    const saveResp = await fetch("/api/mirror/settings", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled, channel_id: channelId }),
    });
    const saveData = await saveResp.json();
    if (!saveResp.ok) throw new Error(saveData.detail || `HTTP ${saveResp.status}`);
    renderMirrorCoverage(saveData);

    if (channelId) {
      setMirrorTestResult("", "Testing channel access & post permissions via Telegram...");
      const testResp = await fetch("/api/mirror/test", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ channel_id: channelId }),
      });
      const testData = await testResp.json();
      if (!testResp.ok) throw new Error(testData.detail || `HTTP ${testResp.status}`);
      setMirrorTestResult("ok", `✓ ${testData.message}`);
      showToast(`Mirror channel verified: ${testData.title || testData.channel_id}`, "success");
    } else {
      setMirrorTestResult("ok", "Mirror backup disabled and saved.");
      showToast("Mirror settings saved.", "success");
    }
    await loadSystemStatus();
  } catch (err) {
    setMirrorTestResult("danger", err.message);
    showToast(`Mirror setup error: ${err.message}`, "error");
  } finally {
    els.saveTestMirrorBtn.disabled = false;
  }
}

async function runMirrorBackfill() {
  if (els.mirrorBackfillMenuBtn) els.mirrorBackfillMenuBtn.disabled = true;
  if (els.mirrorBackfillModalBtn) els.mirrorBackfillModalBtn.disabled = true;
  try {
    const resp = await fetch("/api/mirror/backfill", { method: "POST" });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    closeMirrorModal();
    showToast(
      `Queued Mirror Backfill Job #${data.job.id} — check Live Job Queue for progress.`,
      "success"
    );
    await loadJobs();
  } catch (err) {
    showToast(`Mirror backfill: ${err.message}`, "error");
    if (String(err.message || "").includes("Enable Mirror Backup")) {
      openMirrorSettingsModal();
    }
  } finally {
    if (els.mirrorBackfillMenuBtn) els.mirrorBackfillMenuBtn.disabled = false;
    if (els.mirrorBackfillModalBtn) els.mirrorBackfillModalBtn.disabled = false;
  }
}

async function runNormalizeCreators() {
  if (!els.normalizeCreatorsBtn) return;
  els.normalizeCreatorsBtn.disabled = true;
  try {
    const dryResp = await fetch("/api/normalize-creators", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ dry_run: true, use_ai: true }),
    });
    const dryData = await dryResp.json();
    if (!dryResp.ok) throw new Error(dryData.detail || `HTTP ${dryResp.status}`);
    if (!dryData.updated) {
      showToast(`Checked ${dryData.scanned} rows — creator tags already look clean!`, "info");
      return;
    }
    const ok = window.confirm(
      `Found ${dryData.updated} archive row(s) with generic category tags or missing creator names (out of ${dryData.scanned} scanned).\n\nApply cleaned creator names and tags now?`
    );
    if (!ok) return;
    const applyResp = await fetch("/api/normalize-creators", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ dry_run: false, use_ai: true }),
    });
    const applyData = await applyResp.json();
    if (!applyResp.ok) throw new Error(applyData.detail || `HTTP ${applyResp.status}`);
    showToast(`Cleaned up ${applyData.updated} archive row(s)!`, "success");
    await Promise.all([loadFacets(), loadSets()]);
  } catch (err) {
    showToast(`Tag cleanup failed: ${err.message}`, "error");
  } finally {
    els.normalizeCreatorsBtn.disabled = false;
  }
}

async function exportCsv() {
  els.exportCsvBtn.disabled = true;
  try {
    const resp = await fetch("/api/export-csv", { method: "POST" });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    showToast(`Exported ${data.exported_rows} rows to ${data.filename}`, "success");
  } catch (err) {
    showToast(`Export failed: ${err.message}`, "error");
  } finally {
    els.exportCsvBtn.disabled = false;
  }
}

async function loadCreatorAliases() {
  try {
    const resp = await fetch("/api/aliases");
    if (!resp.ok) return;
    const data = await resp.json();
    state.aliasesData = data.aliases || [];
    if (els.aliasCountSummary) {
      els.aliasCountSummary.textContent = `${state.aliasesData.length} alias mapping(s) active — applied automatically on sync & edits.`;
    }
  } catch {}
}

function renderDirectoryItems() {
  if (!els.directoryListContainer) return;
  const kind = state.directoryKind || "creators";
  if (els.directoryAliasPanel) {
    els.directoryAliasPanel.hidden = kind !== "aliases";
  }
  const q = (els.directorySearchInput?.value || "").trim().toLowerCase();

  if (kind === "aliases") {
    els.directoryListContainer.innerHTML = "";
    const filtered = (state.aliasesData || []).filter(
      (a) =>
        !q ||
        String(a.alias || "").toLowerCase().includes(q) ||
        String(a.canonical_name || "").toLowerCase().includes(q)
    );
    if (!filtered.length) {
      els.directoryListContainer.innerHTML = '<div class="subtitle">No aliases saved yet. Add a variant mapping above.</div>';
      return;
    }
    const frag = document.createDocumentFragment();
    for (const al of filtered) {
      const row = document.createElement("div");
      row.className = "alias-row-item";
      const pair = document.createElement("div");
      pair.className = "alias-row-pair";
      const aBadge = document.createElement("span");
      aBadge.className = "badge";
      aBadge.textContent = al.alias;
      const arr = document.createElement("span");
      arr.textContent = "→";
      const cBadge = document.createElement("span");
      cBadge.className = "creator-badge";
      cBadge.textContent = al.canonical_name;
      cBadge.title = "Filter archive by this canonical creator";
      cBadge.addEventListener("click", () => {
        state.creator = al.canonical_name;
        if (els.filterCreator) els.filterCreator.value = al.canonical_name;
        state.offset = 0;
        highlightActiveChips();
        closeDirectoryModal();
        loadSets();
      });
      pair.append(aBadge, arr, cBadge);

      const delBtn = document.createElement("button");
      delBtn.type = "button";
      delBtn.className = "btn btn-xs btn-danger";
      delBtn.textContent = "🗑 Delete";
      delBtn.addEventListener("click", async () => {
        const r = await fetch(`/api/aliases/${encodeURIComponent(al.id)}`, { method: "DELETE" });
        if (!r.ok) {
          showToast("Failed to delete alias", "error");
          return;
        }
        const d = await r.json();
        state.aliasesData = d.aliases || [];
        if (els.aliasCountSummary) {
          els.aliasCountSummary.textContent = `${state.aliasesData.length} alias mapping(s) active — applied automatically on sync & edits.`;
        }
        renderDirectoryItems();
        showToast(`Deleted alias ${al.alias}`, "info");
      });
      row.append(pair, delBtn);
      frag.appendChild(row);
    }
    els.directoryListContainer.appendChild(frag);
    return;
  }

  const data = state.facetsData;
  els.directoryListContainer.innerHTML = "";
  if (!data) {
    els.directoryListContainer.innerHTML = '<div class="subtitle">Loading directory...</div>';
    return;
  }
  const items = [];

  if (kind === "creators") {
    for (const c of data.top_creators || []) {
      if (!q || String(c.name || "").toLowerCase().includes(q)) {
        items.push({
          label: c.name,
          count: c.count,
          onClick: () => {
            state.creator = c.name;
            els.filterCreator.value = c.name;
            state.offset = 0;
            highlightActiveChips();
            closeDirectoryModal();
            loadSets();
          },
        });
      }
    }
  } else if (kind === "tags") {
    for (const t of data.top_tags || []) {
      if (!q || String(t.tag || "").toLowerCase().includes(q)) {
        items.push({
          label: t.tag,
          count: t.count,
          onClick: () => {
            state.tag = t.tag;
            els.filterTag.value = t.tag;
            state.offset = 0;
            highlightActiveChips();
            closeDirectoryModal();
            loadSets();
          },
        });
      }
    }
  } else {
    for (const s of data.source_sites || []) {
      if (!q || String(s.site || "").toLowerCase().includes(q)) {
        items.push({
          label: `Site: ${s.site}`,
          count: s.count,
          onClick: () => {
            state.source_site = s.site;
            els.filterSource.value = s.site;
            state.offset = 0;
            closeDirectoryModal();
            loadSets();
          },
        });
      }
    }
    for (const ch of data.source_channels || []) {
      const lbl = `${ch.title || `Channel ${ch.channel_id}`}`;
      if (!q || lbl.toLowerCase().includes(q) || String(ch.channel_id).includes(q)) {
        items.push({
          label: `TG: ${lbl}`,
          count: ch.grouped_count || ch.row_count || 0,
          onClick: () => {
            state.source_channel_id = String(ch.channel_id);
            if (els.archiveChannelSelect) els.archiveChannelSelect.value = state.source_channel_id;
            state.offset = 0;
            closeDirectoryModal();
            loadSets();
          },
        });
      }
    }
  }

  if (!items.length) {
    els.directoryListContainer.innerHTML = '<div class="subtitle">No matching entries found.</div>';
    return;
  }
  const frag = document.createDocumentFragment();
  for (const it of items) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "directory-item";
    const lblSpan = document.createElement("span");
    lblSpan.textContent = it.label;
    const cntSpan = document.createElement("span");
    cntSpan.className = "directory-item-count";
    cntSpan.textContent = `(${it.count})`;
    btn.append(lblSpan, cntSpan);
    btn.addEventListener("click", it.onClick);
    frag.appendChild(btn);
  }
  els.directoryListContainer.appendChild(frag);
}

async function openDirectoryModal(initialKind = null) {
  if (!els.directoryModal) return;
  if (typeof initialKind === "string" && initialKind) {
    state.directoryKind = initialKind;
  }
  if (els.directoryKindSeg) {
    for (const b of els.directoryKindSeg.querySelectorAll("button[data-kind]")) {
      b.classList.toggle("active", (b.dataset.kind || "") === state.directoryKind);
    }
  }
  els.directoryModal.hidden = false;
  if (els.directorySearchInput) {
    els.directorySearchInput.value = "";
    els.directorySearchInput.focus();
  }
  await Promise.all([
    state.facetsData
      ? fetch("/api/facets?top_n=100").then((r) => (r.ok ? r.json() : null)).then((d) => { if (d) state.facetsData = d; }).catch(() => {})
      : loadFacets(),
    loadCreatorAliases(),
  ]);
  renderDirectoryItems();
}

function closeDirectoryModal() {
  if (els.directoryModal) els.directoryModal.hidden = true;
}

// ---------- Pass 3: Batched AI Clean Up Uncategorized Organizer ----------

function _buildAiOrgScopePayload() {
  const scope = els.aiOrgScopeSelect?.value || "uncategorized";
  const limitVal = Number(els.aiOrgLimitSelect?.value || 40);
  const batchSize = Number(els.aiOrgBatchSizeSelect?.value || 40);
  const payload = {
    uncategorized_only: scope !== "selected",
    batch_size: batchSize > 0 ? batchSize : 40,
  };
  if (limitVal > 0) payload.limit = limitVal;
  if (scope === "selected" && state.aiOrg.selectedKeys.length) {
    payload.set_group_keys = state.aiOrg.selectedKeys;
  } else if (scope === "current_filters") {
    if (state.source_site) payload.source_site = state.source_site;
    if (state.source_channel_id) payload.source_channel_id = Number(state.source_channel_id);
  }
  return payload;
}

function _syncAiOrgButtons() {
  const st = state.aiOrg.status;
  const running = st === "running";
  const paused = st === "paused";
  if (els.aiOrgStartBtn) els.aiOrgStartBtn.hidden = running || paused;
  if (els.aiOrgPauseBtn) els.aiOrgPauseBtn.hidden = !running;
  if (els.aiOrgResumeBtn) els.aiOrgResumeBtn.hidden = !paused;
  if (els.aiOrgStopBtn) els.aiOrgStopBtn.hidden = !(running || paused);

  const count = state.aiOrg.approvedKeys.size;
  if (els.aiOrgSelectedSummary) {
    els.aiOrgSelectedSummary.textContent = `${count} set(s) selected to apply`;
  }
  if (els.aiOrgCommitBtn) {
    els.aiOrgCommitBtn.disabled = count === 0;
    els.aiOrgCommitBtn.textContent = `💾 Apply Approved Changes (${count})`;
  }
}

async function refreshAiOrganizerEstimate() {
  if (!els.aiOrgEstimateBox) return;
  els.aiOrgEstimateBox.className = "inline-alert info";
  els.aiOrgEstimateBox.textContent = "Calculating matching sets & token estimate...";
  try {
    const resp = await fetch("/api/ai/organize/estimate", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(_buildAiOrgScopePayload()),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    state.aiOrg.lastEstimate = data;
    state.aiOrg.recentBatches = data.recent_batches || [];

    const hasRevertable = state.aiOrg.recentBatches.some((b) => !b.reverted_at);
    if (els.aiOrgUndoLastBtn) {
      els.aiOrgUndoLastBtn.hidden = !hasRevertable;
    }

    if (!data.has_api_key) {
      els.aiOrgEstimateBox.className = "inline-alert warn";
      els.aiOrgEstimateBox.textContent = `${data.total_matching_sets} matching set(s) found — configure an AI key in ⚙ AI Settings first.`;
      if (els.aiOrgStartBtn) els.aiOrgStartBtn.disabled = true;
    } else if (!data.planned_sets) {
      els.aiOrgEstimateBox.className = "inline-alert info";
      els.aiOrgEstimateBox.textContent = "No Uncategorized sets match this filter — everything looks organized!";
      if (els.aiOrgStartBtn) els.aiOrgStartBtn.disabled = true;
    } else {
      els.aiOrgEstimateBox.className = "inline-alert info";
      els.aiOrgEstimateBox.textContent =
        `Found ${data.total_matching_sets} matching set(s) · Planning ${data.planned_sets} set(s) in ${data.estimated_batches} batch(es) ` +
        `(~${Number(data.estimated_input_tokens || 0).toLocaleString()} in + ~${Number(data.estimated_output_tokens || 0).toLocaleString()} out tokens, ` +
        `est. ~$${Number(data.estimated_cost_usd || 0).toFixed(4)} on ${data.provider}/${data.model}). Text metadata only.`;
      if (els.aiOrgStartBtn) els.aiOrgStartBtn.disabled = false;
    }
  } catch (err) {
    els.aiOrgEstimateBox.className = "inline-alert error";
    els.aiOrgEstimateBox.textContent = `Estimate failed: ${err.message}`;
  }
}

function renderAiOrganizerReview() {
  if (!els.aiOrgReviewList) return;
  const suggs = state.aiOrg.suggestions || [];
  if (els.aiOrgReviewToolbar) {
    els.aiOrgReviewToolbar.hidden = suggs.length === 0;
  }
  const showUnchanged = Boolean(els.aiOrgShowUnchangedChk?.checked);
  const visible = showUnchanged ? suggs : suggs.filter((s) => s.has_change || state.aiOrg.editedByKey.has(s.set_group_key));

  els.aiOrgReviewList.innerHTML = "";
  if (!suggs.length) {
    els.aiOrgReviewList.innerHTML = '<div class="subtitle">Run Dry-Run Preview above to inspect proposed creator &amp; tag edits before saving.</div>';
    _syncAiOrgButtons();
    return;
  }
  if (!visible.length) {
    els.aiOrgReviewList.innerHTML = '<div class="subtitle">All scanned sets had insufficient text evidence to change (toggle "Show unchanged" to inspect or edit manually).</div>';
    _syncAiOrgButtons();
    return;
  }

  const frag = document.createDocumentFragment();
  for (const s of visible) {
    const gk = s.set_group_key;
    const edited = state.aiOrg.editedByKey.get(gk) || {};
    const curCreator = edited.creator !== undefined ? edited.creator : (s.creator || "");
    const curChar = edited.character !== undefined ? edited.character : (s.character || "");
    const curTags = edited.added_tags !== undefined ? edited.added_tags : (s.added_tags || "");

    const row = document.createElement("div");
    row.className = "org-review-row";

    const chk = document.createElement("input");
    chk.type = "checkbox";
    chk.checked = state.aiOrg.approvedKeys.has(gk);
    chk.addEventListener("change", () => {
      if (chk.checked) state.aiOrg.approvedKeys.add(gk);
      else state.aiOrg.approvedKeys.delete(gk);
      _syncAiOrgButtons();
    });

    const srcCol = document.createElement("div");
    srcCol.className = "org-review-src";
    const confCls = s.confidence === "high" ? "conf-high" : s.confidence === "medium" ? "conf-medium" : "conf-low";
    const titleLine = document.createElement("div");
    titleLine.className = "org-review-src-title";
    titleLine.innerHTML = `<span class="conf-pill ${confCls}">${escapeHtml(s.confidence || "low")}</span> ${escapeHtml(s.folder_name || gk)}`;
    const metaLine = document.createElement("div");
    metaLine.className = "org-review-src-meta";
    const srcLabel = s.channel_title || s.source_site || "archive";
    const filesHint = (s.sample_filenames || []).length ? ` · Files: ${s.sample_filenames.slice(0, 2).join(", ")}` : "";
    metaLine.textContent = `[${srcLabel}] ${s.caption || "(no caption)"}${filesHint}`;
    const reasonLine = document.createElement("div");
    reasonLine.className = "org-review-src-meta";
    reasonLine.textContent = `Reason: ${s.reason || "—"}`;
    srcCol.append(titleLine, metaLine, reasonLine);

    const editCol = document.createElement("div");
    editCol.className = "org-review-edits";

    const inpCreator = document.createElement("input");
    inpCreator.type = "text";
    inpCreator.value = curCreator;
    inpCreator.placeholder = "Creator (#Name)";
    inpCreator.setAttribute("list", "canonicalCreatorsDatalist");
    inpCreator.addEventListener("input", () => {
      const prev = state.aiOrg.editedByKey.get(gk) || {};
      state.aiOrg.editedByKey.set(gk, { ...prev, creator: inpCreator.value.trim() });
      if (inpCreator.value.trim()) {
        state.aiOrg.approvedKeys.add(gk);
        chk.checked = true;
      }
      _syncAiOrgButtons();
    });

    const inpChar = document.createElement("input");
    inpChar.type = "text";
    inpChar.value = curChar;
    inpChar.placeholder = "Character (optional)";
    inpChar.addEventListener("input", () => {
      const prev = state.aiOrg.editedByKey.get(gk) || {};
      state.aiOrg.editedByKey.set(gk, { ...prev, character: inpChar.value.trim() });
    });

    const inpTags = document.createElement("input");
    inpTags.type = "text";
    inpTags.value = curTags;
    inpTags.placeholder = "Add #tags";
    inpTags.addEventListener("input", () => {
      const prev = state.aiOrg.editedByKey.get(gk) || {};
      state.aiOrg.editedByKey.set(gk, { ...prev, added_tags: inpTags.value.trim() });
    });

    editCol.append(inpCreator, inpChar, inpTags);
    row.append(chk, srcCol, editCol);
    frag.appendChild(row);
  }
  els.aiOrgReviewList.appendChild(frag);
  _syncAiOrgButtons();
}

function _applyRunSnapshot(run) {
  state.aiOrg.status = run.status || "idle";
  const prevLen = (state.aiOrg.suggestions || []).length;
  const newSuggs = run.suggestions || [];
  state.aiOrg.suggestions = newSuggs;

  // Auto-check high & medium confidence items with concrete changes on first appearance
  for (let i = prevLen; i < newSuggs.length; i++) {
    const s = newSuggs[i];
    if (s.has_change && (s.confidence === "high" || s.confidence === "medium")) {
      state.aiOrg.approvedKeys.add(s.set_group_key);
    }
  }

  if (els.aiOrgProgressWrap) els.aiOrgProgressWrap.hidden = false;
  const pct = run.total_sets > 0 ? Math.min(100, Math.round((run.processed_sets / run.total_sets) * 100)) : 100;
  if (els.aiOrgProgressBar) els.aiOrgProgressBar.style.width = `${pct}%`;
  if (els.aiOrgProgressText) {
    let txt = `Batch ${run.completed_batches || 0}/${run.total_batches || 0} (${run.processed_sets || 0}/${run.total_sets || 0} sets) · ${run.status}`;
    if (run.rate_limit_wait_sec > 0) {
      txt = `⏳ Rate limit (429) backoff: waiting ${run.rate_limit_wait_sec}s · ${newSuggs.length} suggestion(s) ready`;
    } else if (run.error_text) {
      txt = run.error_text;
    }
    els.aiOrgProgressText.textContent = txt;
  }
  const usageStr = `${Number(run.input_tokens || 0).toLocaleString()} in + ${Number(run.output_tokens || 0).toLocaleString()} out · ~$${Number(run.estimated_cost_usd || 0).toFixed(4)}`;
  if (els.aiOrgUsageLive) els.aiOrgUsageLive.textContent = usageStr;
  if (els.aiOrgActualUsageBadge) els.aiOrgActualUsageBadge.textContent = usageStr;

  renderAiOrganizerReview();
  _syncAiOrgButtons();
}

async function _pollAiOrganizerRun(runId) {
  if (state.aiOrg.runId !== runId || !els.aiOrganizerModal || els.aiOrganizerModal.hidden) return;
  try {
    const resp = await fetch(`/api/ai/organize/runs/${encodeURIComponent(runId)}`);
    if (!resp.ok) return;
    const data = await resp.json();
    const run = data.run;
    _applyRunSnapshot(run);
    if (run.status === "running") {
      state.aiOrg.pollTimer = setTimeout(() => _pollAiOrganizerRun(runId), 650);
    } else {
      state.aiOrg.pollTimer = null;
      if (run.status === "completed") {
        showToast(`AI Dry-Run complete: ${run.suggestions?.length || 0} set(s) analyzed`, "success");
      } else if (run.status === "error") {
        showToast(run.error_text || "AI organizer error", "error");
      }
    }
  } catch {
    state.aiOrg.pollTimer = setTimeout(() => _pollAiOrganizerRun(runId), 1500);
  }
}

async function openAiOrganizerModal({ selectedOnly = false } = {}) {
  if (!els.aiOrganizerModal) return;
  if (state.aiOrg.pollTimer) {
    clearTimeout(state.aiOrg.pollTimer);
    state.aiOrg.pollTimer = null;
  }
  const selKeys = selectedOnly ? selectedGroupKeys() : [];
  state.aiOrg = {
    runId: null,
    pollTimer: null,
    status: "idle",
    suggestions: [],
    approvedKeys: new Set(),
    editedByKey: new Map(),
    recentBatches: [],
    lastEstimate: null,
    selectedKeys: selKeys,
  };
  if (els.aiOrgScopeSelect) {
    const selOpt = els.aiOrgScopeSelect.querySelector('option[value="selected"]');
    if (selKeys.length > 0) {
      if (selOpt) {
        selOpt.hidden = false;
        selOpt.textContent = `Selected Sets (${selKeys.length})`;
      }
      els.aiOrgScopeSelect.value = "selected";
    } else {
      if (selOpt) selOpt.hidden = true;
      els.aiOrgScopeSelect.value = (state.source_site || state.source_channel_id) ? "current_filters" : "uncategorized";
    }
  }
  if (els.aiOrgProgressWrap) els.aiOrgProgressWrap.hidden = true;
  if (els.aiOrgReviewToolbar) els.aiOrgReviewToolbar.hidden = true;
  renderAiOrganizerReview();
  els.aiOrganizerModal.hidden = false;
  await refreshAiOrganizerEstimate();
}

function closeAiOrganizerModal() {
  if (state.aiOrg.pollTimer) {
    clearTimeout(state.aiOrg.pollTimer);
    state.aiOrg.pollTimer = null;
  }
  if (els.aiOrganizerModal) els.aiOrganizerModal.hidden = true;
}

async function startAiOrganizerRun() {
  state.aiOrg.suggestions = [];
  state.aiOrg.approvedKeys.clear();
  state.aiOrg.editedByKey.clear();
  try {
    const resp = await fetch("/api/ai/organize/runs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(_buildAiOrgScopePayload()),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    const run = data.run;
    state.aiOrg.runId = run.run_id;
    _applyRunSnapshot(run);
    if (run.status === "running") {
      _pollAiOrganizerRun(run.run_id);
    }
  } catch (err) {
    showToast(`Failed to start AI organizer: ${err.message}`, "error");
  }
}

async function controlAiOrganizerRun(action) {
  const runId = state.aiOrg.runId;
  if (!runId) return;
  try {
    const resp = await fetch(`/api/ai/organize/runs/${encodeURIComponent(runId)}/${action}`, { method: "POST" });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    if (action === "resume" && state.aiOrg.pollTimer === null && data.run?.status === "running") {
      _pollAiOrganizerRun(runId);
    }
    _applyRunSnapshot(data.run);
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function commitAiOrganizerApproved() {
  const approved = [];
  for (const s of state.aiOrg.suggestions || []) {
    if (!state.aiOrg.approvedKeys.has(s.set_group_key)) continue;
    const edited = state.aiOrg.editedByKey.get(s.set_group_key) || {};
    const creator_tag = edited.creator !== undefined ? edited.creator : (s.creator || "");
    const ch = edited.character !== undefined ? edited.character : (s.character || "");
    const tags = edited.added_tags !== undefined ? edited.added_tags : (s.added_tags || "");
    approved.push({
      set_group_key: s.set_group_key,
      creator: creator_tag,
      character: ch,
      add_tags: tags,
    });
  }
  if (!approved.length) return;
  if (els.aiOrgCommitBtn) els.aiOrgCommitBtn.disabled = true;
  try {
    const lastEst = state.aiOrg.lastEstimate || {};
    const resp = await fetch("/api/ai/organize/commit", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        items: approved,
        provider: lastEst.provider || "",
        model: lastEst.model || "",
        input_tokens: 0,
        output_tokens: 0,
        estimated_cost_usd: 0,
      }),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    closeAiOrganizerModal();
    showToast(`Applied AI cleanup to ${data.updated_groups || 0} set(s) (${data.updated_rows || 0} row(s))!`, "success");
    await Promise.all([loadFacets(), loadSets()]);
  } catch (err) {
    showToast(`Apply failed: ${err.message}`, "error");
  } finally {
    _syncAiOrgButtons();
  }
}

async function undoLastAiCleanupBatch() {
  if (!window.confirm("Revert the most recent AI cleanup batch back to its previous creator names and tags?")) return;
  try {
    const resp = await fetch("/api/ai/organize/revert", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({}),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    showToast(`Reverted batch #${data.reverted_batch_id} (${data.restored_rows} row(s) restored)`, "success");
    await Promise.all([loadFacets(), loadSets()]);
    await refreshAiOrganizerEstimate();
  } catch (err) {
    showToast(`Undo failed: ${err.message}`, "error");
  }
}

// ---------- Pass 3: One-Time Channel Parsing Rules & Preview Modal ----------

function _applyRuleProfileToForm(rp) {
  const rules = rp || {};
  if (els.crEnabledChk) els.crEnabledChk.checked = Boolean(rules.enabled);
  if (els.crReplyBehaviorSelect) els.crReplyBehaviorSelect.value = rules.reply_thread_behavior || "default";
  if (els.crHashtagStrategySelect) els.crHashtagStrategySelect.value = rules.hashtag_strategy || "first_non_generic";
  if (els.crCreatorRegexes) els.crCreatorRegexes.value = (rules.creator_regexes || []).join("\n");
  if (els.crCharacterRegexes) els.crCharacterRegexes.value = (rules.character_regexes || []).join("\n");
  if (els.crPromoKeywords) els.crPromoKeywords.value = (rules.promo_skip_keywords || []).join(", ");
  if (els.crStripRegexes) els.crStripRegexes.value = (rules.caption_strip_regexes || []).join("\n");
  if (els.crGenericTags) els.crGenericTags.value = (rules.generic_tags || []).join(", ");
  if (els.crPromoRegexes) els.crPromoRegexes.value = (rules.promo_skip_regexes || []).join("\n");
}

function _collectRuleProfileFromForm() {
  const lines = (el) => String(el?.value || "").split(/\r?\n/).map((s) => s.trim()).filter(Boolean);
  const tokens = (el) => String(el?.value || "").split(/[\n,\uff0c]+/).map((s) => s.trim()).filter(Boolean);
  return {
    enabled: Boolean(els.crEnabledChk?.checked),
    creator_regexes: lines(els.crCreatorRegexes),
    character_regexes: lines(els.crCharacterRegexes),
    hashtag_strategy: els.crHashtagStrategySelect?.value || "first_non_generic",
    reply_thread_behavior: els.crReplyBehaviorSelect?.value || "default",
    generic_tags: String(els.crGenericTags?.value || "").split(/[\s,\uff0c]+/).map((s) => s.replace(/^#+/, "").trim()).filter(Boolean),
    promo_skip_keywords: tokens(els.crPromoKeywords),
    promo_skip_regexes: lines(els.crPromoRegexes),
    caption_strip_regexes: lines(els.crStripRegexes),
  };
}

function _renderChannelRulePreviewResults(preview) {
  if (!els.crPreviewList) return;
  const errs = preview?.validation_errors || [];
  if (errs.length && els.crStatusBanner) {
    els.crStatusBanner.className = "inline-alert error";
    els.crStatusBanner.textContent = `Regex validation error: ${errs.join(" | ")}`;
    els.crStatusBanner.hidden = false;
  }
  const rows = preview?.results || [];
  if (els.crPreviewSummary) {
    els.crPreviewSummary.textContent = `${preview?.matched_count || 0} matched · ${preview?.promo_skipped_count || 0} ad(s) skipped · ${rows.length} sample(s)`;
  }
  els.crPreviewList.innerHTML = "";
  if (!rows.length) {
    els.crPreviewList.innerHTML = '<div class="subtitle">No non-empty captions found in this channel sample. Try "Live Telegram Fetch".</div>';
    return;
  }
  const frag = document.createDocumentFragment();
  for (const r of rows) {
    const item = document.createElement("div");
    item.className = "cr-preview-row";

    const left = document.createElement("div");
    left.className = "org-review-src";
    const mHead = document.createElement("div");
    mHead.className = "org-review-src-meta";
    mHead.textContent = `msg #${r.msg_id || "?"}${r.is_comment ? ` (comment on #${r.parent_msg_id || "?"})` : ""}`;
    const mTxt = document.createElement("div");
    mTxt.className = "org-review-src-title";
    mTxt.textContent = r.source_text || "";
    left.append(mHead, mTxt);

    const right = document.createElement("div");
    right.className = "org-review-src";
    const pills = document.createElement("div");
    pills.className = "alias-row-pair";
    if (r.is_promo) {
      pills.innerHTML += `<span class="conf-pill conf-promo">Skipped Ad</span>`;
    } else if (r.creator_name) {
      pills.innerHTML += `<span class="creator-badge">${escapeHtml(r.creator_name)}</span>`;
    } else {
      pills.innerHTML += `<span class="conf-pill conf-low">Uncategorized</span>`;
    }
    if (r.character) {
      pills.innerHTML += `<span class="badge">Char: ${escapeHtml(r.character)}</span>`;
    }
    pills.innerHTML += `<span class="badge">${escapeHtml(r.matched_rule || "none")}</span>`;

    const tagsLine = document.createElement("div");
    tagsLine.className = "org-review-src-meta";
    tagsLine.textContent = r.all_tags ? `Tags: ${r.all_tags}` : "Tags: —";
    right.append(pills, tagsLine);

    item.append(left, right);
    frag.appendChild(item);
  }
  els.crPreviewList.appendChild(frag);
}

async function previewChannelRulesLive() {
  const cid = state.channelRules.channelId;
  if (!cid) return;
  try {
    const resp = await fetch(`/api/telegram/channels/${encodeURIComponent(cid)}/rules/preview`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        rule_profile: _collectRuleProfileFromForm(),
        samples: state.channelRules.samples.length ? state.channelRules.samples : null,
        sample_source: els.crSampleSourceSelect?.value || "auto",
      }),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    if (els.crStatusBanner && (data.validation_errors || []).length === 0 && els.crStatusBanner.classList.contains("error")) {
      els.crStatusBanner.hidden = true;
    }
    _renderChannelRulePreviewResults(data);
  } catch (err) {
    if (els.crPreviewSummary) els.crPreviewSummary.textContent = `Preview failed: ${err.message}`;
  }
}

async function loadChannelRuleSamples() {
  const cid = state.channelRules.channelId;
  if (!cid) return;
  const src = els.crSampleSourceSelect?.value || "auto";
  if (els.crLoadSamplesBtn) els.crLoadSamplesBtn.disabled = true;
  if (els.crPreviewSummary) els.crPreviewSummary.textContent = "Sampling text-only captions...";
  try {
    const resp = await fetch(`/api/telegram/channels/${encodeURIComponent(cid)}/samples?sample_source=${encodeURIComponent(src)}&limit=25`);
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    state.channelRules.samples = data.samples || [];
    state.channelRules.sampleSource = data.sample_source || src;
    await previewChannelRulesLive();
  } catch (err) {
    showToast(`Sample failed: ${err.message}`, "error");
  } finally {
    if (els.crLoadSamplesBtn) els.crLoadSamplesBtn.disabled = false;
  }
}

async function proposeChannelRulesWithAiClick() {
  const cid = state.channelRules.channelId;
  if (!cid) return;
  if (els.crAiProposeBtn) els.crAiProposeBtn.disabled = true;
  if (els.crStatusBanner) {
    els.crStatusBanner.className = "inline-alert info";
    els.crStatusBanner.textContent = "Analyzing ~25 text-only channel captions with AI (1 call)...";
    els.crStatusBanner.hidden = false;
  }
  try {
    const resp = await fetch(`/api/telegram/channels/${encodeURIComponent(cid)}/analyze-rules`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        sample_source: els.crSampleSourceSelect?.value || "auto",
        limit: 25,
        save: false,
      }),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    state.channelRules.samples = data.samples || [];
    _applyRuleProfileToForm(data.proposed_rules || {});
    if (data.preview) {
      _renderChannelRulePreviewResults(data.preview);
    }
    const u = data.usage || {};
    if (els.crStatusBanner) {
      els.crStatusBanner.className = "inline-alert success";
      els.crStatusBanner.textContent = `Proposed rules ready (${u.input_tokens || 0} in + ${u.output_tokens || 0} out tokens on ${data.model || "AI"}). Review live matches below, then click Save Rules.`;
      els.crStatusBanner.hidden = false;
    }
  } catch (err) {
    if (els.crStatusBanner) {
      els.crStatusBanner.className = "inline-alert error";
      els.crStatusBanner.textContent = `AI proposal failed: ${err.message}`;
      els.crStatusBanner.hidden = false;
    }
    showToast(`Channel rule proposal failed: ${err.message}`, "error");
  } finally {
    if (els.crAiProposeBtn) els.crAiProposeBtn.disabled = false;
  }
}

async function openChannelRulesModal(channelId, title) {
  if (!els.channelRulesModal) return;
  state.channelRules.channelId = Number(channelId);
  state.channelRules.title = title || `Channel ${channelId}`;
  state.channelRules.samples = [];
  if (els.channelRulesSubtitle) {
    els.channelRulesSubtitle.textContent = `${state.channelRules.title} (${channelId})`;
  }
  if (els.crStatusBanner) els.crStatusBanner.hidden = true;
  if (els.crPreviewList) els.crPreviewList.innerHTML = '<div class="subtitle">Loading channel rules &amp; samples...</div>';
  els.channelRulesModal.hidden = false;

  try {
    const resp = await fetch(`/api/telegram/channels/${encodeURIComponent(channelId)}/rules`);
    if (resp.ok) {
      const data = await resp.json();
      _applyRuleProfileToForm(data.rule_profile || {});
    }
  } catch {}
  await loadChannelRuleSamples();
}

function closeChannelRulesModal() {
  if (state.channelRules.previewTimer) {
    clearTimeout(state.channelRules.previewTimer);
    state.channelRules.previewTimer = null;
  }
  if (els.channelRulesModal) els.channelRulesModal.hidden = true;
}

async function saveChannelRulesClick() {
  const cid = state.channelRules.channelId;
  if (!cid) return;
  if (els.saveChannelRulesBtn) els.saveChannelRulesBtn.disabled = true;
  try {
    const resp = await fetch(`/api/telegram/channels/${encodeURIComponent(cid)}/rules`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(_collectRuleProfileFromForm()),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    closeChannelRulesModal();
    showToast(`Saved channel parsing rules for ${state.channelRules.title}`, "success");
    await loadTelegramChannels();
    if (state.activeTab === "provider:telegram") {
      await renderProviderTab("telegram");
    }
  } catch (err) {
    if (els.crStatusBanner) {
      els.crStatusBanner.className = "inline-alert error";
      els.crStatusBanner.textContent = `Save failed: ${err.message}`;
      els.crStatusBanner.hidden = false;
    }
    showToast(err.message, "error");
  } finally {
    if (els.saveChannelRulesBtn) els.saveChannelRulesBtn.disabled = false;
  }
}

async function deleteChannelRulesClick() {
  const cid = state.channelRules.channelId;
  if (!cid || !window.confirm("Clear custom channel rules and revert to default parser?")) return;
  try {
    const resp = await fetch(`/api/telegram/channels/${encodeURIComponent(cid)}/rules`, { method: "DELETE" });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    closeChannelRulesModal();
    showToast("Cleared channel parsing rules", "info");
    await loadTelegramChannels();
    if (state.activeTab === "provider:telegram") {
      await renderProviderTab("telegram");
    }
  } catch (err) {
    showToast(err.message, "error");
  }
}

function renderStorageHealthBody(report) {
  if (!els.storageHealthBody) return;
  const disk = report.disk || {};
  const dbi = report.database || {};
  const thumbs = report.thumbnails || {};
  const hosted = report.hosted_media || {};
  const temp = report.temp || {};
  const orphans = temp.orphan_dirs || [];
  const liveDirs = temp.live_temp_dirs || [];

  const syncLabel = dbi.synchronous === 1 ? "NORMAL (1)" : dbi.synchronous === 2 ? "FULL (2)" : String(dbi.synchronous ?? "?");
  const orphanRowsHtml = orphans.length
    ? `<ul class="health-dir-list">${orphans
        .map(
          (d) =>
            `<li><span>[${escapeHtml(d.location)}] ${escapeHtml(d.name)} (${d.file_count} files)</span><span>${escapeHtml(formatBytes(d.size_bytes))}</span></li>`
        )
        .join("")}</ul>`
    : '<div class="subtitle">Zero orphaned job temp directories found.</div>';

  const liveRowsHtml = liveDirs.length
    ? `<ul class="health-dir-list">${liveDirs
        .map(
          (d) =>
            `<li><span>[${escapeHtml(d.location)}] ${escapeHtml(d.name)} (Protected)</span><span>${escapeHtml(formatBytes(d.size_bytes))}</span></li>`
        )
        .join("")}</ul>`
    : '<div class="subtitle">No active job temp directories on disk.</div>';

  els.storageHealthBody.innerHTML = `
    <div class="health-grid">
      <div class="health-card">
        <span class="health-card-title">Server Disk Space</span>
        <span class="health-card-value">${Number(disk.free_gb || 0).toFixed(2)} GB free</span>
        <span class="health-card-sub">${Number(disk.used_gb || 0).toFixed(2)} / ${Number(disk.total_gb || 0).toFixed(2)} GB (${disk.used_pct || 0}% · Guard ${disk.guard_min_free_gb || 15} GB)</span>
      </div>
      <div class="health-card">
        <span class="health-card-title">SQLite Database</span>
        <span class="health-card-value">${escapeHtml(formatBytes((dbi.db_bytes || 0) + (dbi.wal_bytes || 0)))}</span>
        <span class="health-card-sub">Mode: ${escapeHtml(String(dbi.journal_mode || "").toUpperCase())} · Sync: ${escapeHtml(syncLabel)} · Timeout: ${dbi.busy_timeout || 0}ms · ${dbi.page_count || 0} pages (${dbi.freelist_count || 0} free)</span>
      </div>
      <div class="health-card">
        <span class="health-card-title">Thumbnails &amp; Vault</span>
        <span class="health-card-value">${escapeHtml(formatBytes(thumbs.size_bytes || 0))} thumbs</span>
        <span class="health-card-sub">${Number(thumbs.file_count || 0).toLocaleString()} WebP files · Hosted Vault: ${escapeHtml(formatBytes(hosted.size_bytes || 0))} (${hosted.file_count || 0} files)</span>
      </div>
      <div class="health-card">
        <span class="health-card-title">Temp &amp; Orphan Check</span>
        <span class="health-card-value">${temp.orphan_count || 0} orphan dir(s) (${escapeHtml(formatBytes(temp.orphan_bytes || 0))})</span>
        <span class="health-card-sub">Staging: ${escapeHtml(formatBytes(temp.staging_bytes || 0))} · Archives: ${escapeHtml(formatBytes(temp.archives_bytes || 0))}</span>
      </div>
    </div>
    <div>
      <div class="chips-label" style="margin-bottom:6px;">Verified Orphaned Temp Directories (Safe to Remove)</div>
      ${orphanRowsHtml}
    </div>
    <div>
      <div class="chips-label" style="margin-bottom:6px;">Protected Active / Queued / Paused Job Directories</div>
      ${liveRowsHtml}
    </div>
  `;
  if (els.cleanupOrphansBtn) {
    els.cleanupOrphansBtn.disabled = false;
  }
}

async function openStorageHealthModal() {
  if (!els.storageHealthModal) return;
  els.storageHealthModal.hidden = false;
  if (els.storageHealthBody) {
    els.storageHealthBody.innerHTML = '<div class="subtitle">Inspecting disk, SQLite &amp; temporary directories...</div>';
  }
  try {
    const resp = await fetch("/api/maintenance/storage");
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    renderStorageHealthBody(data);
  } catch (err) {
    if (els.storageHealthBody) {
      els.storageHealthBody.innerHTML = `<div class="inline-alert error">${escapeHtml(err.message)}</div>`;
    }
    showToast(`Failed inspecting storage: ${err.message}`, "error");
  }
}

function closeStorageHealthModal() {
  if (els.storageHealthModal) els.storageHealthModal.hidden = true;
}

async function runCleanupOrphans() {
  if (!els.cleanupOrphansBtn) return;
  els.cleanupOrphansBtn.disabled = true;
  try {
    const resp = await fetch("/api/maintenance/cleanup-orphans", { method: "POST" });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    const freedStr = formatBytes(data.reclaimed_bytes || 0) || "0 B";
    showToast(
      `Cleaned ${data.removed_count || 0} orphan dir(s) (${freedStr} reclaimed) & optimized SQLite.`,
      "success"
    );
    await Promise.all([openStorageHealthModal(), loadSystemStatus()]);
  } catch (err) {
    showToast(`Cleanup failed: ${err.message}`, "error");
  } finally {
    if (els.cleanupOrphansBtn) els.cleanupOrphansBtn.disabled = false;
  }
}

async function runBackupDbToTelegram() {
  if (els.backupDbBtn) els.backupDbBtn.disabled = true;
  showToast("Creating verified encrypted archiver.db backup & uploading to Telegram...", "info");
  try {
    const resp = await fetch("/api/maintenance/backup-db", { method: "POST" });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
    const encStr = formatBytes(data.encrypted_bytes || 0);
    const mirrorNote = data.mirrored_count ? " + mirrored" : "";
    showToast(`DB Backup uploaded (${encStr}, quick_check: ${data.quick_check}${mirrorNote})!`, "success");
  } catch (err) {
    showToast(`Database backup failed: ${err.message}`, "error");
  } finally {
    if (els.backupDbBtn) els.backupDbBtn.disabled = false;
  }
}

function _pauseBackgroundCardVideos() {
  for (const vid of document.querySelectorAll("video")) {
    if (els.thumbLightboxModal && els.thumbLightboxModal.contains(vid)) continue;
    try {
      if (!vid.paused) vid.pause();
    } catch {}
  }
}

function _applyLightboxTransform() {
  if (!els.lightboxMediaFrame || !els.lightboxStage) return;
  const lb = state.lightbox;
  const z = Math.max(1, Math.min(4, Number(lb.zoom) || 1));
  lb.zoom = z;
  const maxPanX = ((els.lightboxStage.clientWidth || 600) * (z - 1)) / 2;
  const maxPanY = ((els.lightboxStage.clientHeight || 500) * (z - 1)) / 2;
  lb.panX = z <= 1.01 ? 0 : Math.max(-maxPanX, Math.min(maxPanX, lb.panX || 0));
  lb.panY = z <= 1.01 ? 0 : Math.max(-maxPanY, Math.min(maxPanY, lb.panY || 0));
  els.lightboxMediaFrame.style.transform = `translate3d(${lb.panX}px, ${lb.panY}px, 0) scale(${z})`;
  els.lightboxStage.classList.toggle("is-zoomed", z > 1.05);
  if (els.lightboxZoomResetBtn) {
    els.lightboxZoomResetBtn.textContent = `${Math.round(z * 100)}%`;
  }
}

function _resetLightboxZoom() {
  state.lightbox.zoom = 1;
  state.lightbox.panX = 0;
  state.lightbox.panY = 0;
  _applyLightboxTransform();
}

const filmstripToggle = document.getElementById("filmstripToggle");
filmstripToggle.addEventListener("click", () => {
  const visible = filmstripToggle.getAttribute("aria-pressed") === "true";
  filmstripToggle.setAttribute("aria-pressed", String(!visible));
  renderLightboxFilmstrip();
});

let viewerOpener;
function renderLightboxFilmstrip() {
  if (!els.lightboxFilmstrip) return;
  const lb = state.lightbox;
  filmstripToggle.hidden = lb.slides.length <= 1;
  if (filmstripToggle.hidden || filmstripToggle.getAttribute("aria-pressed") === "false") {
    els.lightboxFilmstrip.hidden = true;
    els.lightboxFilmstrip.innerHTML = "";
    return;
  }
  els.lightboxFilmstrip.hidden = false;
  const total = lb.slides.length;
  const restoreTileFocus = els.lightboxFilmstrip.contains(document.activeElement);
  const half = 12;
  const maxTiles = 25;
  let start = Math.max(0, lb.index - half);
  let end = Math.min(total - 1, start + maxTiles - 1);
  if (end - start + 1 < maxTiles && start > 0) {
    start = Math.max(0, end - maxTiles + 1);
  }

  els.lightboxFilmstrip.innerHTML = "";
  const frag = document.createDocumentFragment();
  for (let i = start; i <= end; i += 1) {
    const s = lb.slides[i];
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = `filmstrip-tile ${i === lb.index ? "active" : ""}`.trim();
    btn.tabIndex = i === lb.index ? 0 : -1;
    if (i === lb.index) btn.setAttribute("aria-current", "true");
    btn.title = s.label || `Slide ${i + 1}`;
    btn.setAttribute("aria-label", `Jump to slide ${i + 1}`);
    const tImg = document.createElement("img");
    tImg.src = s.url;
    tImg.alt = "";
    tImg.loading = "lazy";
    tImg.decoding = "async";
    btn.appendChild(tImg);
    if (s.media_type === "video") {
      const dot = document.createElement("span");
      dot.className = "filmstrip-video-dot";
      dot.textContent = "🎬";
      btn.appendChild(dot);
    }
    btn.addEventListener("click", (e) => {
      e.stopPropagation();
      state.lightbox.index = i;
      renderLightboxSlide(false);
    });
    frag.appendChild(btn);
  }
  els.lightboxFilmstrip.appendChild(frag);
  const activeTile = els.lightboxFilmstrip.querySelector(".filmstrip-tile.active");
  if (restoreTileFocus) activeTile?.focus({ preventScroll: true });
  if (activeTile && activeTile.scrollIntoView) {
    try {
      activeTile.scrollIntoView({ behavior: "auto", inline: "center", block: "nearest" });
    } catch {}
  }
}

function openThumbLightbox(slides, startIdx, title, item = null) {
  if (!els.thumbLightboxModal || !slides || !slides.length) return;
  _pauseBackgroundCardVideos();
  state.lightbox = {
    slides: [...slides],
    index: startIdx || 0,
    title: title || "Preview",
    item: item || null,
    zoom: 1,
    panX: 0,
    panY: 0,
  };
  if (els.lightboxFavBtn) {
    els.lightboxFavBtn.hidden = !item;
    if (item) {
      const isFav = Boolean(item.is_favorite);
      els.lightboxFavBtn.classList.toggle("is-fav", isFav);
      els.lightboxFavBtn.textContent = isFav ? "★ Starred" : "☆ Favorite";
      els.lightboxFavBtn.setAttribute("aria-pressed", isFav ? "true" : "false");
    }
  }
  if (els.lightboxEditBtn) {
    els.lightboxEditBtn.hidden = !item;
  }
  viewerOpener = document.activeElement;
  els.thumbLightboxModal.hidden = false;
  renderLightboxSlide();
  els.closeLightboxBtn.focus({ preventScroll: true });
}

function closeThumbLightbox() {
  if (els.thumbLightboxModal) {
    for (const vid of els.thumbLightboxModal.querySelectorAll("video")) {
      try {
        vid.pause();
        vid.removeAttribute("src");
        vid.load();
      } catch {}
    }
    clearTimeout(_lightboxScrubTimer);
    els.thumbLightboxModal.hidden = true;
    // A favorite change can reorder or remove the opener while the viewer stays open.
    if (viewerOpener && !viewerOpener.isConnected) {
      const key = viewerOpener.closest(".set-card")?.dataset.cardKey;
      const card = [...els.cardsContainer.querySelectorAll(".set-card")].find(el => el.dataset.cardKey === key);
      viewerOpener = card?.querySelector(".stage-lightbox-btn") || els.favoritesOnlyBtn;
    }
    viewerOpener?.focus({ preventScroll: true });
    viewerOpener = null;
  }
  _resetLightboxZoom();
}

let _lightboxScrubTimer = null;

function renderLightboxSlide(deferImgLoad = false) {
  const lb = state.lightbox;
  if (!lb.slides.length) {
    closeThumbLightbox();
    return;
  }
  if (els.thumbLightboxModal) {
    for (const vid of els.thumbLightboxModal.querySelectorAll("video")) {
      try {
        vid.pause();
      } catch {}
    }
  }
  _resetLightboxZoom();
  lb.index = ((lb.index % lb.slides.length) + lb.slides.length) % lb.slides.length;
  const cur = lb.slides[lb.index];
  const isMulti = lb.slides.length > 1;
  if (els.lightboxTitle) {
    const lbSlideLbl = formatSlideDisplayLabel(cur);
    els.lightboxTitle.textContent = lbSlideLbl ? `${lb.title} — ${lbSlideLbl}` : lb.title;
  }
  if (els.lightboxMediaBadge) {
    if (cur.media_type === "video") {
      els.lightboxMediaBadge.textContent = "🎬 Video";
      els.lightboxMediaBadge.className = "thumb-media-badge static is-video";
      els.lightboxMediaBadge.hidden = false;
    } else if (cur.media_type === "image") {
      els.lightboxMediaBadge.textContent = "🖼️ Photo";
      els.lightboxMediaBadge.className = "thumb-media-badge static is-photo";
      els.lightboxMediaBadge.hidden = false;
    } else {
      els.lightboxMediaBadge.hidden = true;
    }
  }
  if (els.lightboxCounter) {
    els.lightboxCounter.hidden = !isMulti;
    els.lightboxCounter.textContent = `${lb.index + 1} / ${lb.slides.length}`;
  }
  if (els.lightboxPrevBtn) els.lightboxPrevBtn.hidden = !isMulti;
  if (els.lightboxNextBtn) els.lightboxNextBtn.hidden = !isMulti;
  if (els.lightboxScrubRow && els.lightboxScrub) {
    els.lightboxScrubRow.hidden = !isMulti;
    els.lightboxScrub.max = String(lb.slides.length);
    els.lightboxScrub.value = String(lb.index + 1);
  }
  if (els.lightboxOrigLink) {
    if (cur.source_post_url) {
      els.lightboxOrigLink.href = cur.source_post_url;
      els.lightboxOrigLink.hidden = false;
    } else {
      els.lightboxOrigLink.hidden = true;
    }
  }
  if (_lightboxScrubTimer) {
    clearTimeout(_lightboxScrubTimer);
    _lightboxScrubTimer = null;
  }
  if (els.lightboxImg) {
    if (deferImgLoad) {
      _lightboxScrubTimer = setTimeout(() => {
        _lightboxScrubTimer = null;
        if (state.lightbox.slides[state.lightbox.index] === cur) {
          els.lightboxImg.src = cur.url;
        }
      }, 40);
    } else {
      els.lightboxImg.src = cur.url;
    }
  }
  renderLightboxFilmstrip();
}

function resetAllFilters() {
  state.q = "";
  state.creator = "";
  state.tag = "";
  state.source_site = "";
  state.source_channel_id = "";
  state.favorites_only = false;
  state.uncategorized_only = false;
  state.grouped = false;
  state.media_type = "";
  state.batch_num = "";
  state.date_from = "";
  state.date_to = "";
  state.sort = "recently_added";
  state.seed = "";
  state.offset = 0;

  els.searchInput.value = "";
  els.filterCreator.value = "";
  els.filterTag.value = "";
  els.filterSource.value = "";
  if (els.archiveChannelSelect) els.archiveChannelSelect.value = "";
  els.filterBatch.value = "";
  els.filterDateFrom.value = "";
  els.filterDateTo.value = "";
  if (els.archiveSortSelect) els.archiveSortSelect.value = "recently_added";
  if (els.reshuffleBtn) els.reshuffleBtn.hidden = true;
  if (els.favoritesOnlyBtn) {
    els.favoritesOnlyBtn.setAttribute("aria-pressed", "false");
    els.favoritesOnlyBtn.classList.remove("is-active");
  }
  if (els.uncategorizedOnlyBtn) {
    els.uncategorizedOnlyBtn.setAttribute("aria-pressed", "false");
    els.uncategorizedOnlyBtn.classList.remove("is-active");
  }
  if (els.groupedToggleBtn) {
    els.groupedToggleBtn.setAttribute("aria-pressed", "false");
    els.groupedToggleBtn.classList.remove("is-active");
  }
  syncModeBadgeCounts();
  if (els.mediaTypeSeg) {
    for (const b of els.mediaTypeSeg.querySelectorAll("button")) {
      b.classList.toggle("active", !b.dataset.media);
    }
  }

  highlightActiveChips();
  loadSets();
}

function bindEvents() {
  function debouncedSearch() {
    // Invalidate the prior response immediately, including during the debounce.
    cancelPendingSearch();
    state.offset = 0;
    searchTimer = setTimeout(loadSets, 220);
  }

  els.searchInput.addEventListener("input", (e) => {
    state.q = e.target.value.trim();
    debouncedSearch();
  });
  els.clearSearchBtn.addEventListener("click", () => {
    state.q = "";
    els.searchInput.value = "";
    state.offset = 0;
    loadSets();
  });
  els.filterCreator.addEventListener("input", (e) => {
    state.creator = e.target.value.trim();
    highlightActiveChips();
    debouncedSearch();
  });
  els.filterTag.addEventListener("input", (e) => {
    state.tag = e.target.value.trim();
    highlightActiveChips();
    debouncedSearch();
  });
  els.filterSource.addEventListener("change", (e) => {
    state.source_site = e.target.value;
    state.offset = 0;
    loadSets();
  });
  els.filterBatch.addEventListener("input", (e) => {
    state.batch_num = e.target.value.trim();
    debouncedSearch();
  });
  els.filterDateFrom.addEventListener("change", (e) => {
    state.date_from = e.target.value;
    state.offset = 0;
    loadSets();
  });
  els.filterDateTo.addEventListener("change", (e) => {
    state.date_to = e.target.value;
    state.offset = 0;
    loadSets();
  });

  if (els.layoutModeSeg) {
    for (const btn of els.layoutModeSeg.querySelectorAll("button[data-layout]")) {
      btn.addEventListener("click", () => applyUiLayout(btn.dataset.layout || "studio"));
    }
  }
  if (els.sidebarCollapseBtn) {
    els.sidebarCollapseBtn.addEventListener("click", () => {
      applySidebarCollapsed(!state.sidebarCollapsed);
    });
  }
  if (els.mobileSidebarBtn) {
    els.mobileSidebarBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      if (document.body.classList.contains("sidebar-mobile-open")) closeMobileSidebar();
      else openMobileSidebar();
    });
  }
  if (els.sidebarCloseBtn) els.sidebarCloseBtn.addEventListener("click", closeMobileSidebar);
  if (els.sidebarBackdrop) els.sidebarBackdrop.addEventListener("click", closeMobileSidebar);
  if (els.mobileHeaderMoreBtn) {
    els.mobileHeaderMoreBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      const open = !document.body.classList.contains("mobile-actions-open");
      document.body.classList.toggle("mobile-actions-open", open);
      els.mobileHeaderMoreBtn.setAttribute("aria-expanded", String(open));
    });
  }
  if (els.diskPillBtn && els.diskArea) {
    els.diskPillBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      const next = !els.diskArea.classList.contains("is-open");
      els.diskArea.classList.toggle("is-open", next);
      els.diskPillBtn.setAttribute("aria-expanded", String(next));
    });
  }

  document.addEventListener("click", (e) => {
    if (els.diskArea && !els.diskArea.contains(e.target)) {
      els.diskArea.classList.remove("is-open");
      if (els.diskPillBtn) els.diskPillBtn.setAttribute("aria-expanded", "false");
    }
    if (
      document.body.classList.contains("mobile-actions-open") &&
      !e.target.closest("#headerActionsCluster") &&
      !e.target.closest("#mobileHeaderMoreBtn")
    ) {
      document.body.classList.remove("mobile-actions-open");
      if (els.mobileHeaderMoreBtn) els.mobileHeaderMoreBtn.setAttribute("aria-expanded", "false");
    }
  });

  if (els.archiveSortSelect) {
    els.archiveSortSelect.addEventListener("change", (e) => {
      state.sort = e.target.value || "recently_added";
      if ((state.sort === "random" || state.sort === "shuffle") && !state.seed) {
        state.seed = Math.random().toString(36).slice(2, 10);
      }
      state.offset = 0;
      loadSets();
    });
  }
  if (els.reshuffleBtn) {
    els.reshuffleBtn.addEventListener("click", () => {
      state.sort = "random";
      if (els.archiveSortSelect) els.archiveSortSelect.value = "random";
      state.seed = Math.random().toString(36).slice(2, 10);
      state.offset = 0;
      loadSets();
    });
  }
  if (els.archiveChannelSelect) {
    els.archiveChannelSelect.addEventListener("change", (e) => {
      state.source_channel_id = e.target.value || "";
      state.offset = 0;
      loadSets();
    });
  }
  if (els.favoritesOnlyBtn) {
    els.favoritesOnlyBtn.addEventListener("click", () => {
      setFavoritesOnly(!state.favorites_only);
      state.offset = 0;
      loadSets();
    });
  }
  if (els.uncategorizedOnlyBtn) {
    els.uncategorizedOnlyBtn.addEventListener("click", () => {
      state.uncategorized_only = !state.uncategorized_only;
      els.uncategorizedOnlyBtn.setAttribute("aria-pressed", String(state.uncategorized_only));
      els.uncategorizedOnlyBtn.classList.toggle("is-active", state.uncategorized_only);
      state.offset = 0;
      loadSets();
    });
  }
  if (els.groupedToggleBtn) {
    els.groupedToggleBtn.addEventListener("click", () => {
      state.grouped = !state.grouped;
      els.groupedToggleBtn.setAttribute("aria-pressed", String(state.grouped));
      els.groupedToggleBtn.classList.toggle("is-active", state.grouped);
      syncModeBadgeCounts();
      state.offset = 0;
      loadSets();
    });
  }
  if (els.mediaTypeSeg) {
    for (const btn of els.mediaTypeSeg.querySelectorAll("button[data-media]")) {
      btn.addEventListener("click", () => {
        state.media_type = btn.dataset.media || "";
        for (const b of els.mediaTypeSeg.querySelectorAll("button[data-media]")) {
          b.classList.toggle("active", b === btn);
        }
        state.offset = 0;
        loadSets();
      });
    }
  }
  if (els.gridDensitySeg) {
    for (const btn of els.gridDensitySeg.querySelectorAll("button[data-density]")) {
      btn.addEventListener("click", () => applyGridDensity(btn.dataset.density || "comfortable"));
    }
  }
  if (els.tagsDirectoryBtn) {
    els.tagsDirectoryBtn.addEventListener("click", () => openDirectoryModal());
  }
  if (els.openAliasManagerMenuBtn) {
    els.openAliasManagerMenuBtn.addEventListener("click", () => {
      closeMaintenanceMenu();
      openDirectoryModal("aliases");
    });
  }
  if (els.closeDirectoryModalBtn) {
    els.closeDirectoryModalBtn.addEventListener("click", closeDirectoryModal);
  }
  if (els.directoryModal) {
    els.directoryModal.addEventListener("click", (e) => {
      if (e.target === els.directoryModal) closeDirectoryModal();
    });
  }
  if (els.directorySearchInput) {
    els.directorySearchInput.addEventListener("input", renderDirectoryItems);
  }
  if (els.directoryKindSeg) {
    for (const btn of els.directoryKindSeg.querySelectorAll("button[data-kind]")) {
      btn.addEventListener("click", () => {
        state.directoryKind = btn.dataset.kind || "creators";
        for (const b of els.directoryKindSeg.querySelectorAll("button[data-kind]")) {
          b.classList.toggle("active", b === btn);
        }
        renderDirectoryItems();
      });
    }
  }
  if (els.aliasCreateForm) {
    els.aliasCreateForm.addEventListener("submit", async (e) => {
      e.preventDefault();
      const alias = els.aliasInput?.value.trim() || "";
      const canon = els.aliasCanonicalInput?.value.trim() || "";
      if (!alias || !canon) return;
      const btn = document.getElementById("addAliasBtn");
      if (btn) btn.disabled = true;
      try {
        const resp = await fetch("/api/aliases", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ alias, canonical_name: canon }),
        });
        const data = await resp.json();
        if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
        state.aliasesData = data.aliases || [];
        if (els.aliasInput) els.aliasInput.value = "";
        if (els.aliasCanonicalInput) els.aliasCanonicalInput.value = "";
        if (els.aliasCountSummary) {
          els.aliasCountSummary.textContent = `${state.aliasesData.length} alias mapping(s) active — applied automatically on sync & edits.`;
        }
        renderDirectoryItems();
        showToast(`Saved alias ${data.alias.alias} → ${data.alias.canonical_name}`, "success");
      } catch (err) {
        showToast(`Alias save failed: ${err.message}`, "error");
      } finally {
        if (btn) btn.disabled = false;
      }
    });
  }
  if (els.applyAliasesBtn) {
    els.applyAliasesBtn.addEventListener("click", async () => {
      els.applyAliasesBtn.disabled = true;
      try {
        const dryResp = await fetch("/api/aliases/apply", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ dry_run: true }),
        });
        const dry = await dryResp.json();
        if (!dryResp.ok) throw new Error(dry.detail || `HTTP ${dryResp.status}`);
        if (!dry.updated_groups) {
          showToast("All existing archive sets already match your canonical alias map.", "info");
          return;
        }
        const ok = window.confirm(
          `Apply aliases across ${dry.updated_groups} grouped set(s) (${dry.updated_rows} row(s))?\n\nExample: ${dry.samples?.[0]?.old_creator || ""} → ${dry.samples?.[0]?.new_creator || ""}`
        );
        if (!ok) return;
        const appResp = await fetch("/api/aliases/apply", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ dry_run: false }),
        });
        const appData = await appResp.json();
        if (!appResp.ok) throw new Error(appData.detail || `HTTP ${appResp.status}`);
        showToast(`Normalized ${appData.updated_groups} grouped set(s) (${appData.updated_rows} row(s))!`, "success");
        await Promise.all([loadFacets(), loadSets()]);
      } catch (err) {
        showToast(`Alias sweep failed: ${err.message}`, "error");
      } finally {
        els.applyAliasesBtn.disabled = false;
      }
    });
  }

  // Inline Metadata Edit & Bulk Curation
  if (els.editSetCreator) {
    els.editSetCreator.addEventListener("input", _syncEditSetAliasOffer);
  }
  if (els.closeEditSetModalBtn) els.closeEditSetModalBtn.addEventListener("click", closeEditSetModal);
  if (els.cancelEditSetModalBtn) els.cancelEditSetModalBtn.addEventListener("click", closeEditSetModal);
  if (els.editSetModal) {
    els.editSetModal.addEventListener("click", (e) => {
      if (e.target === els.editSetModal) closeEditSetModal();
    });
  }
  if (els.editSetForm) {
    els.editSetForm.addEventListener("submit", async (e) => {
      e.preventDefault();
      const gk = state.editingGroupKey;
      if (!gk) return;
      const saveBtn = document.getElementById("saveEditSetBtn");
      if (saveBtn) saveBtn.disabled = true;
      try {
        const newCreatorVal = els.editSetCreator.value.trim();
        if (els.editSetSaveAliasChk?.checked && state.editingOldCreator && newCreatorVal) {
          await fetch("/api/aliases", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              alias: state.editingOldCreator,
              canonical_name: newCreatorVal,
            }),
          }).catch(() => {});
        }
        const resp = await fetch("/api/sets/metadata", {
          method: "PATCH",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            set_group_key: gk,
            creator_name: newCreatorVal,
            caption: els.editSetCaption.value.trim(),
            all_tags: els.editSetTags.value.trim(),
          }),
        });
        const data = await resp.json();
        if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
        closeEditSetModal();
        for (const item of state.currentItems) {
          if (item.set_group_key !== gk) continue;
          item.creator_name = data.creator_name;
          item.caption = data.caption;
          item.catalog_caption = "";
          item.all_tags = data.all_tags;
        }
        for (const cardEl of Array.from(els.cardsContainer.querySelectorAll(".set-card"))) {
          if (cardEl.dataset.groupKey !== gk) continue;
          const matchItem = state.currentItems.find(
            (it) => String(it.card_key || it.set_group_key) === cardEl.dataset.cardKey
          );
          if (matchItem) cardEl.replaceWith(createSetCard(matchItem));
        }
        if (state.lightbox.item && state.lightbox.item.set_group_key === gk && els.lightboxTitle) {
          state.lightbox.title = data.creator_name || state.lightbox.item.refcode_code || data.caption || "Archive Preview";
          renderLightboxSlide(false);
        }
        showToast(`Updated metadata (${data.updated_rows || 1} row(s))`, "success");
        loadFacets();
      } catch (err) {
        showToast(`Failed updating metadata: ${err.message}`, "error");
      } finally {
        if (saveBtn) saveBtn.disabled = false;
      }
    });
  }

  // Pass 3: AI Organizer Modal Bindings
  if (els.openAiOrganizerBtn) {
    els.openAiOrganizerBtn.addEventListener("click", () => openAiOrganizerModal({ selectedOnly: false }));
  }
  if (els.aiTabOrganizerBtn) {
    els.aiTabOrganizerBtn.addEventListener("click", () => openAiOrganizerModal({ selectedOnly: false }));
  }
  if (els.bulkAiCleanBtn) {
    els.bulkAiCleanBtn.addEventListener("click", () => openAiOrganizerModal({ selectedOnly: true }));
  }
  if (els.closeAiOrganizerBtn) els.closeAiOrganizerBtn.addEventListener("click", closeAiOrganizerModal);
  if (els.cancelAiOrganizerBtn) els.cancelAiOrganizerBtn.addEventListener("click", closeAiOrganizerModal);
  if (els.aiOrganizerModal) {
    els.aiOrganizerModal.addEventListener("click", (e) => {
      if (e.target === els.aiOrganizerModal) closeAiOrganizerModal();
    });
  }
  for (const sel of [els.aiOrgScopeSelect, els.aiOrgLimitSelect, els.aiOrgBatchSizeSelect]) {
    if (sel) sel.addEventListener("change", refreshAiOrganizerEstimate);
  }
  if (els.aiOrgStartBtn) els.aiOrgStartBtn.addEventListener("click", startAiOrganizerRun);
  if (els.aiOrgPauseBtn) els.aiOrgPauseBtn.addEventListener("click", () => controlAiOrganizerRun("pause"));
  if (els.aiOrgResumeBtn) els.aiOrgResumeBtn.addEventListener("click", () => controlAiOrganizerRun("resume"));
  if (els.aiOrgStopBtn) els.aiOrgStopBtn.addEventListener("click", () => controlAiOrganizerRun("stop"));
  if (els.aiOrgCommitBtn) els.aiOrgCommitBtn.addEventListener("click", commitAiOrganizerApproved);
  if (els.aiOrgUndoLastBtn) els.aiOrgUndoLastBtn.addEventListener("click", undoLastAiCleanupBatch);
  if (els.aiOrgShowUnchangedChk) els.aiOrgShowUnchangedChk.addEventListener("change", renderAiOrganizerReview);
  if (els.aiOrgSelectHighBtn) {
    els.aiOrgSelectHighBtn.addEventListener("click", () => {
      state.aiOrg.approvedKeys.clear();
      for (const s of state.aiOrg.suggestions || []) {
        if (s.confidence === "high" && s.has_change) state.aiOrg.approvedKeys.add(s.set_group_key);
      }
      renderAiOrganizerReview();
    });
  }
  if (els.aiOrgSelectSuggestedBtn) {
    els.aiOrgSelectSuggestedBtn.addEventListener("click", () => {
      state.aiOrg.approvedKeys.clear();
      for (const s of state.aiOrg.suggestions || []) {
        if (s.has_change) state.aiOrg.approvedKeys.add(s.set_group_key);
      }
      renderAiOrganizerReview();
    });
  }
  if (els.aiOrgSelectAllBtn) {
    els.aiOrgSelectAllBtn.addEventListener("click", () => {
      for (const s of state.aiOrg.suggestions || []) {
        state.aiOrg.approvedKeys.add(s.set_group_key);
      }
      renderAiOrganizerReview();
    });
  }
  if (els.aiOrgSelectNoneBtn) {
    els.aiOrgSelectNoneBtn.addEventListener("click", () => {
      state.aiOrg.approvedKeys.clear();
      renderAiOrganizerReview();
    });
  }

  // Pass 3: Channel Parsing Rules Modal Bindings
  if (els.closeChannelRulesBtn) els.closeChannelRulesBtn.addEventListener("click", closeChannelRulesModal);
  if (els.cancelChannelRulesBtn) els.cancelChannelRulesBtn.addEventListener("click", closeChannelRulesModal);
  if (els.channelRulesModal) {
    els.channelRulesModal.addEventListener("click", (e) => {
      if (e.target === els.channelRulesModal) closeChannelRulesModal();
    });
  }
  if (els.crLoadSamplesBtn) els.crLoadSamplesBtn.addEventListener("click", loadChannelRuleSamples);
  if (els.crSampleSourceSelect) els.crSampleSourceSelect.addEventListener("change", loadChannelRuleSamples);
  if (els.crAiProposeBtn) els.crAiProposeBtn.addEventListener("click", proposeChannelRulesWithAiClick);
  if (els.crTestLiveBtn) els.crTestLiveBtn.addEventListener("click", previewChannelRulesLive);
  if (els.saveChannelRulesBtn) els.saveChannelRulesBtn.addEventListener("click", saveChannelRulesClick);
  if (els.crDeleteRulesBtn) els.crDeleteRulesBtn.addEventListener("click", deleteChannelRulesClick);
  for (const fieldEl of [
    els.crReplyBehaviorSelect,
    els.crHashtagStrategySelect,
    els.crCreatorRegexes,
    els.crCharacterRegexes,
    els.crPromoKeywords,
    els.crStripRegexes,
    els.crGenericTags,
    els.crPromoRegexes,
  ]) {
    if (fieldEl) {
      fieldEl.addEventListener("input", () => {
        if (state.channelRules.previewTimer) clearTimeout(state.channelRules.previewTimer);
        state.channelRules.previewTimer = setTimeout(previewChannelRulesLive, 350);
      });
    }
  }

  if (els.bulkSelectToggleBtn) {
    els.bulkSelectToggleBtn.addEventListener("click", () => toggleBulkSelectMode());
  }
  els.bulkSelectAllBtn.addEventListener("click", selectAllResults);
  els.bulkSelectPageBtn.addEventListener("click", () => {
    for (const item of state.currentItems) state.selectedCards.set(item.card_key, selectionCard(item));
    toggleBulkSelectMode(true);
  });
  els.bulkClearSelectionBtn.addEventListener("click", () => {
    state.selectedCards.clear();
    toggleBulkSelectMode(true);
  });
  if (els.bulkDoneBtn) {
    els.bulkDoneBtn.addEventListener("click", () => toggleBulkSelectMode(false));
  }
  if (els.bulkCopyLinksBtn) {
    els.bulkCopyLinksBtn.addEventListener("click", () => {
      const urls = [...selectionTotals().links];
      if (!urls.length) {
        showToast("No Telegram volume links in selected sets", "info");
        return;
      }
      copyText(urls.join("\n"), `Copied ${urls.length} Telegram link(s) across ${state.selectedCards.size} set(s)!`);
    });
  }
  const runBulkUpdatePayload = async (payload, okMsg) => {
    let updated = 0;
    const keys = payload.set_group_keys;
    for (let start = 0; start < keys.length; start += 500) {
      try {
        const resp = await fetch("/api/sets/bulk-update", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({...payload, set_group_keys: keys.slice(start, start + 500)}),
        });
        const data = await resp.json();
        if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
        updated += data.updated_groups || 0;
      } catch (error) {
        if (updated) await Promise.all([loadSets(), loadFacets()]);
        throw new Error(`${updated} groups updated before failure. ${error.message}`);
      }
    }
    showToast(`${okMsg} (${updated} groups)`, "success");
    if (payload.is_favorite && state.sort === "recently_favorited") state.offset = 0;
    await Promise.all([loadSets(), loadFacets()]);
  };
  if (els.bulkFavBtn) {
    els.bulkFavBtn.addEventListener("click", async () => {
      if (!state.selectedCards.size) return;
      try {
        await runBulkUpdatePayload(
          { set_group_keys: selectedGroupKeys(), is_favorite: true },
          "Starred selected sets"
        );
      } catch (err) {
        showToast(err.message, "error");
      }
    });
  }
  if (els.bulkUnfavBtn) {
    els.bulkUnfavBtn.addEventListener("click", async () => {
      if (!state.selectedCards.size) return;
      try {
        await runBulkUpdatePayload(
          { set_group_keys: selectedGroupKeys(), is_favorite: false },
          "Unstarred selected sets"
        );
      } catch (err) {
        showToast(err.message, "error");
      }
    });
  }
  if (els.bulkEditBtn) els.bulkEditBtn.addEventListener("click", openBulkEditModal);
  if (els.closeBulkEditModalBtn) els.closeBulkEditModalBtn.addEventListener("click", closeBulkEditModal);
  if (els.cancelBulkEditModalBtn) els.cancelBulkEditModalBtn.addEventListener("click", closeBulkEditModal);
  if (els.bulkEditModal) {
    els.bulkEditModal.addEventListener("click", (e) => {
      if (e.target === els.bulkEditModal) closeBulkEditModal();
    });
  }
  if (els.bulkEditForm) {
    els.bulkEditForm.addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!state.selectedCards.size) return;
      const body = { set_group_keys: selectedGroupKeys() };
      const creator_tag = els.bulkEditCreator.value.trim();
      const addTags = els.bulkEditAddTags.value.trim();
      const repTags = els.bulkEditReplaceTags.value.trim();
      if (creator_tag) body.creator_name = creator_tag;
      if (addTags) body.add_tags = addTags;
      if (repTags) body.all_tags = repTags;
      if (!creator_tag && !addTags && !repTags) {
        showToast("Enter at least one field to update", "info");
        return;
      }
      const btn = document.getElementById("saveBulkEditBtn");
      if (btn) btn.disabled = true;
      try {
        await runBulkUpdatePayload(body, "Batch updated");
        closeBulkEditModal();
      } catch (err) {
        showToast(`Batch edit failed: ${err.message}`, "error");
      } finally {
        if (btn) btn.disabled = false;
      }
    });
  }

  // Lightbox Controls + Click/Double-Tap/Pinch/Pan/Swipe Gestures
  if (els.closeLightboxBtn) els.closeLightboxBtn.addEventListener("click", closeThumbLightbox);
  if (els.thumbLightboxModal) {
    els.thumbLightboxModal.addEventListener("click", (e) => {
      if (e.target === els.thumbLightboxModal) closeThumbLightbox();
    });
  }
  if (els.lightboxPrevBtn) {
    els.lightboxPrevBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      state.lightbox.index -= 1;
      renderLightboxSlide();
    });
  }
  if (els.lightboxNextBtn) {
    els.lightboxNextBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      state.lightbox.index += 1;
      renderLightboxSlide();
    });
  }
  if (els.lightboxZoomInBtn) {
    els.lightboxZoomInBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      state.lightbox.zoom = Math.min(4, (state.lightbox.zoom || 1) + 0.5);
      _applyLightboxTransform();
    });
  }
  if (els.lightboxZoomOutBtn) {
    els.lightboxZoomOutBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      state.lightbox.zoom = Math.max(1, (state.lightbox.zoom || 1) - 0.5);
      _applyLightboxTransform();
    });
  }
  if (els.lightboxZoomResetBtn) {
    els.lightboxZoomResetBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      _resetLightboxZoom();
    });
  }
  if (els.lightboxFavBtn) {
    els.lightboxFavBtn.addEventListener("click", () => {
      if (state.lightbox.item) toggleGroupFavorite(state.lightbox.item);
    });
  }
  if (els.lightboxEditBtn) {
    els.lightboxEditBtn.addEventListener("click", () => {
      if (state.lightbox.item) openEditSetModal(state.lightbox.item);
    });
  }
  if (els.lightboxScrub) {
    els.lightboxScrub.addEventListener("input", () => {
      state.lightbox.index = Math.max(0, Number(els.lightboxScrub.value || 1) - 1);
      renderLightboxSlide(true);
    });
    els.lightboxScrub.addEventListener("change", () => {
      state.lightbox.index = Math.max(0, Number(els.lightboxScrub.value || 1) - 1);
      renderLightboxSlide(false);
    });
  }
  if (els.lightboxImg) {
    els.lightboxImg.addEventListener("load", () => {
      const lb = state.lightbox;
      if (lb.slides.length > 1) {
        const nextUrl = lb.slides[(lb.index + 1) % lb.slides.length]?.url;
        const prevUrl = lb.slides[(lb.index - 1 + lb.slides.length) % lb.slides.length]?.url;
        for (const u of [nextUrl, prevUrl]) {
          if (u) {
            const pre = new Image();
            pre.src = u;
          }
        }
      }
    });
  }
  if (els.lightboxStage) {
    let dragging = false;
    let dragMoved = false;
    let dragStartX = 0;
    let dragStartY = 0;
    let panBaseX = 0;
    let panBaseY = 0;
    let lastTouchTapTs = 0;
    let touchStartX = 0;
    let touchStartY = 0;
    let touchLastX = 0;
    let touchLastY = 0;
    let touchPanBaseX = 0;
    let touchPanBaseY = 0;
    let wasPinching = false;
    let pinchStartDist = 0;
    let pinchStartZoom = 1;

    els.lightboxStage.addEventListener("wheel", (e) => {
      e.preventDefault();
      const delta = e.deltaY < 0 ? 0.35 : -0.35;
      state.lightbox.zoom = Math.max(1, Math.min(4, (state.lightbox.zoom || 1) + delta));
      _applyLightboxTransform();
    }, { passive: false });

    els.lightboxStage.addEventListener("mousedown", (e) => {
      if (e.button !== 0 || e.target.closest("button")) return;
      dragging = true;
      dragMoved = false;
      dragStartX = e.clientX;
      dragStartY = e.clientY;
      panBaseX = state.lightbox.panX || 0;
      panBaseY = state.lightbox.panY || 0;
      if (state.lightbox.zoom > 1.05) els.lightboxStage.classList.add("is-dragging");
    });

    window.addEventListener("mousemove", (e) => {
      if (!dragging) return;
      const dx = e.clientX - dragStartX;
      const dy = e.clientY - dragStartY;
      if (Math.hypot(dx, dy) > 5) dragMoved = true;
      if (state.lightbox.zoom > 1.05) {
        state.lightbox.panX = panBaseX + dx;
        state.lightbox.panY = panBaseY + dy;
        _applyLightboxTransform();
      }
    });

    window.addEventListener("mouseup", () => {
      if (!dragging) return;
      dragging = false;
      els.lightboxStage.classList.remove("is-dragging");
    });

    if (els.lightboxImg) {
      els.lightboxImg.addEventListener("click", (e) => {
        if (dragMoved) {
          dragMoved = false;
          return;
        }
        if (Date.now() - lastTouchTapTs < 450) return;
        e.stopPropagation();
        if (state.lightbox.zoom > 1.05) {
          _resetLightboxZoom();
        } else {
          state.lightbox.zoom = 2;
          _applyLightboxTransform();
        }
      });
    }

    els.lightboxStage.addEventListener("touchstart", (e) => {
      if (e.target.closest("button")) return;
      if (e.touches.length === 2) {
        wasPinching = true;
        const t1 = e.touches[0];
        const t2 = e.touches[1];
        pinchStartDist = Math.hypot(t2.clientX - t1.clientX, t2.clientY - t1.clientY);
        pinchStartZoom = state.lightbox.zoom || 1;
        return;
      }
      if (e.touches.length === 1) {
        wasPinching = false;
        const t = e.touches[0];
        touchStartX = touchLastX = t.clientX;
        touchStartY = touchLastY = t.clientY;
        touchPanBaseX = state.lightbox.panX || 0;
        touchPanBaseY = state.lightbox.panY || 0;
      }
    }, { passive: true });

    els.lightboxStage.addEventListener("touchmove", (e) => {
      if (e.touches.length === 2 && pinchStartDist > 0) {
        e.preventDefault();
        const t1 = e.touches[0];
        const t2 = e.touches[1];
        const dist = Math.hypot(t2.clientX - t1.clientX, t2.clientY - t1.clientY);
        state.lightbox.zoom = Math.max(1, Math.min(4, pinchStartZoom * (dist / pinchStartDist)));
        _applyLightboxTransform();
        return;
      }
      if (e.touches.length === 1) {
        const t = e.touches[0];
        touchLastX = t.clientX;
        touchLastY = t.clientY;
        if (state.lightbox.zoom > 1.05) {
          e.preventDefault();
          state.lightbox.panX = touchPanBaseX + (t.clientX - touchStartX);
          state.lightbox.panY = touchPanBaseY + (t.clientY - touchStartY);
          _applyLightboxTransform();
        }
      }
    }, { passive: false });

    els.lightboxStage.addEventListener("touchend", (e) => {
      if (e.touches.length > 0) return;
      if (wasPinching) {
        wasPinching = false;
        pinchStartDist = 0;
        return;
      }
      const dx = touchLastX - touchStartX;
      const dy = touchLastY - touchStartY;
      const moved = Math.hypot(dx, dy);

      // Lock horizontal slide-swipe while zoomed in
      if (state.lightbox.zoom <= 1.05 && moved >= 48 && Math.abs(dx) > Math.abs(dy) * 1.2) {
        if (state.lightbox.slides.length > 1) {
          state.lightbox.index += dx < 0 ? 1 : -1;
          renderLightboxSlide();
        }
        return;
      }
      if (moved < 10) {
        const now = Date.now();
        if (now - lastTouchTapTs < 280) {
          lastTouchTapTs = 0;
          if (state.lightbox.zoom > 1.05) _resetLightboxZoom();
          else {
            state.lightbox.zoom = 2;
            _applyLightboxTransform();
          }
        } else {
          lastTouchTapTs = now;
        }
      }
    });
  }

  els.resetFiltersBtn.addEventListener("click", resetAllFilters);
  if (els.filtersToggleBtn && els.archiveFilterDrawer) {
    els.filtersToggleBtn.addEventListener("click", () => {
      const nextHidden = !els.archiveFilterDrawer.hidden;
      els.archiveFilterDrawer.hidden = nextHidden;
      els.filtersToggleBtn.setAttribute("aria-expanded", String(!nextHidden));
    });
  }
  els.copyPwdBtn.addEventListener("click", copyZipPassword);

  const closeMaintenanceMenu = () => {
    if (els.maintenanceMenu) els.maintenanceMenu.hidden = true;
    if (els.maintenanceMenuBtn) els.maintenanceMenuBtn.setAttribute("aria-expanded", "false");
  };
  if (els.maintenanceMenuBtn && els.maintenanceMenu) {
    els.maintenanceMenuBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      const open = els.maintenanceMenu.hidden;
      els.maintenanceMenu.hidden = !open;
      els.maintenanceMenuBtn.setAttribute("aria-expanded", String(open));
    });
    document.addEventListener("click", (e) => {
      if (els.maintenanceDropdownWrap && !els.maintenanceDropdownWrap.contains(e.target)) {
        closeMaintenanceMenu();
      }
    });
  }

  els.backfillDryBtn.addEventListener("click", () => {
    closeMaintenanceMenu();
    runBackfill(true);
  });
  els.backfillLiveBtn.addEventListener("click", () => {
    closeMaintenanceMenu();
    runBackfill(false);
  });
  if (els.backfillThumbsBtn) {
    els.backfillThumbsBtn.addEventListener("click", () => {
      closeMaintenanceMenu();
      runThumbBackfill();
    });
  }
  if (els.normalizeCreatorsBtn) {
    els.normalizeCreatorsBtn.addEventListener("click", () => {
      closeMaintenanceMenu();
      runNormalizeCreators();
    });
  }
  if (els.openMirrorModalBtn) {
    els.openMirrorModalBtn.addEventListener("click", () => {
      closeMaintenanceMenu();
      openMirrorSettingsModal();
    });
  }
  if (els.mirrorBackfillMenuBtn) {
    els.mirrorBackfillMenuBtn.addEventListener("click", () => {
      closeMaintenanceMenu();
      runMirrorBackfill();
    });
  }
  if (els.closeMirrorModalBtn) els.closeMirrorModalBtn.addEventListener("click", closeMirrorModal);
  if (els.cancelMirrorModalBtn) els.cancelMirrorModalBtn.addEventListener("click", closeMirrorModal);
  if (els.mirrorSettingsModal) {
    els.mirrorSettingsModal.addEventListener("click", (e) => {
      if (e.target === els.mirrorSettingsModal) closeMirrorModal();
    });
  }
  if (els.mirrorSettingsForm) {
    els.mirrorSettingsForm.addEventListener("submit", saveAndTestMirrorSettings);
  }
  if (els.mirrorBackfillModalBtn) {
    els.mirrorBackfillModalBtn.addEventListener("click", runMirrorBackfill);
  }
  if (els.storageHealthBtn) {
    els.storageHealthBtn.addEventListener("click", () => {
      closeMaintenanceMenu();
      openStorageHealthModal();
    });
  }
  if (els.closeStorageHealthModalBtn) els.closeStorageHealthModalBtn.addEventListener("click", closeStorageHealthModal);
  if (els.cancelStorageHealthBtn) els.cancelStorageHealthBtn.addEventListener("click", closeStorageHealthModal);
  if (els.storageHealthModal) {
    els.storageHealthModal.addEventListener("click", (e) => {
      if (e.target === els.storageHealthModal) closeStorageHealthModal();
    });
  }
  if (els.refreshStorageHealthBtn) els.refreshStorageHealthBtn.addEventListener("click", openStorageHealthModal);
  if (els.cleanupOrphansBtn) els.cleanupOrphansBtn.addEventListener("click", runCleanupOrphans);
  if (els.backupDbBtn) {
    els.backupDbBtn.addEventListener("click", () => {
      closeMaintenanceMenu();
      runBackupDbToTelegram();
    });
  }
  els.exportCsvBtn.addEventListener("click", () => {
    closeMaintenanceMenu();
    exportCsv();
  });
  if (els.restartServerBtn) {
    els.restartServerBtn.addEventListener("click", () => {
      closeMaintenanceMenu();
      restartServer();
    });
  }

  if (els.jobStatusFilterSeg) {
    for (const btn of els.jobStatusFilterSeg.querySelectorAll("button")) {
      btn.setAttribute("aria-pressed", String(btn.dataset.filter === state.jobStatusFilter));
      btn.addEventListener("click", () => {
        state.jobStatusFilter = btn.dataset.filter || "all";
        for (const b of els.jobStatusFilterSeg.querySelectorAll("button")) {
          b.classList.toggle("active", b === btn);
          b.setAttribute("aria-pressed", String(b === btn));
        }
        renderJobsList();
      });
    }
  }
  els.refreshJobsBtn.addEventListener("click", () => {
    resyncQueueAndTelemetryNow();
  });
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") resyncOnWakeup();
  });
  window.addEventListener("focus", resyncOnWakeup);
  window.addEventListener("online", resyncOnWakeup);
  if (els.parallelExternalLaneToggle) {
    els.parallelExternalLaneToggle.addEventListener("change", async (e) => {
      const enabled = Boolean(e.target.checked);
      els.parallelExternalLaneToggle.disabled = true;
      try {
        const resp = await fetch("/api/worker/concurrency", {
          method: "PUT",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ parallel_external_lane: enabled }),
        });
        const data = await resp.json();
        if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
        els.parallelExternalLaneToggle.checked = Boolean(data.parallel_external_lane);
        showToast(
          data.parallel_external_lane
            ? "Parallel External Lane enabled (non-Telegram jobs run concurrently)."
            : "Parallel External Lane disabled (strict 1-job FIFO).",
          "success"
        );
      } catch (err) {
        els.parallelExternalLaneToggle.checked = !enabled;
        showToast(`Failed to toggle lane concurrency: ${err.message}`, "error");
      } finally {
        els.parallelExternalLaneToggle.disabled = false;
      }
    });
  }
  els.copyLatestLinkBtn.addEventListener("click", () =>
    copyText(state.latestUploadedLink, "Copied latest uploaded Telegram link!")
  );

  // File Drop & Media Host bindings
  const completeFolderBtn = document.getElementById("chooseCompleteFolder");
  completeFolderBtn.hidden = !window.showDirectoryPicker;
  completeFolderBtn.addEventListener("click", chooseCompleteFolder);
  els.dropFilesInput.addEventListener("change", (e) => {
    const entries = Array.from(e.target.files || []).map((file) => ({ file, relpath: file.name }));
    setSelectedDropFiles(entries, false);
  });
  els.dropFolderInput.addEventListener("change", (e) => {
    const entries = Array.from(e.target.files || []).map((file) => ({
      file,
      relpath: file.webkitRelativePath || file.name,
    }));
    setSelectedDropFiles(entries, true);
    e.target.value = "";
  });
  els.dropZone.addEventListener("dragover", (e) => {
    e.preventDefault();
    els.dropZone.classList.add("dragover");
  });
  els.dropZone.addEventListener("dragleave", () => {
    els.dropZone.classList.remove("dragover");
  });
  els.dropZone.addEventListener("drop", async (e) => {
    e.preventDefault();
    els.dropZone.classList.remove("dragover");
    try {
      const {entries, isFolder, directories} = await readDroppedDataTransfer(e.dataTransfer);
      setSelectedDropFiles(entries, isFolder, directories);
    } catch (err) { showToast(err.message, "error"); }
  });
  for (const btn of els.dropModeSeg.querySelectorAll("button")) {
    btn.addEventListener("click", () => {
      if (state.uploadAbort) return;
      state.dropMode = btn.dataset.mode;
      document.getElementById("bulkOptions").hidden = state.dropMode !== "bulk";
      if (state.dropMode === "bulk") {
        showBulkHistory();
        els.cancelUploadBtn.hidden = true;
      } else {
        els.cancelUploadBtn.hidden = !state.interruptedDrop;
      }
      els.startUploadBtn.textContent = "⬆ Start Upload";
      for (const b of els.dropModeSeg.querySelectorAll("button")) {
        b.classList.toggle("active", b === btn);
      }
      els.dropHostOptions.hidden = state.dropMode !== "host";
      els.dropArchiveOptions.hidden = state.dropMode === "host";
    });
  }
  els.startUploadBtn.addEventListener("click", startChunkedUpload);
  els.cancelUploadBtn.addEventListener("click", async () => {
    if (state.uploadAbort) return state.uploadAbort.abort();
    if (!state.interruptedDrop) return;
    const { key, uploadId } = state.interruptedDrop;
    try {
      await discardDrop(key, uploadId);
      state.interruptedDrop = null;
      els.cancelUploadBtn.hidden = true;
      els.dropProgressWrap.hidden = true;
      els.startUploadBtn.textContent = "⬆ Start Upload";
    } catch (error) {
      showToast(error.message, "error");
    }
  });
  els.clearUploadSelectionBtn.addEventListener("click", () => setSelectedDropFiles([], false));
  els.refreshVaultBtn.addEventListener("click", loadHostedMedia);
  els.vaultSearchInput.addEventListener("input", debounce(loadHostedMedia, 200));
  els.purgeExpiredBtn.addEventListener("click", async () => {
    const r = await fetch("/api/hosted/purge-expired", { method: "POST" });
    const d = await r.json();
    showToast(`Purged ${d.purged} expired file(s).`, "info");
    await Promise.all([loadHostedMedia(), loadSystemStatus()]);
  });

  // AI Importer & AI Settings Modal
  els.openAiSettingsBtn.addEventListener("click", openAiSettingsModal);
  els.aiTabSettingsBtn.addEventListener("click", openAiSettingsModal);
  const closeAiModal = () => {
    els.aiSettingsModal.hidden = true;
  };
  els.closeAiModalBtn.addEventListener("click", closeAiModal);
  els.cancelAiModalBtn.addEventListener("click", closeAiModal);
  els.aiSettingsModal.addEventListener("click", (e) => {
    if (e.target === els.aiSettingsModal) closeAiModal();
  });
  els.aiProviderSelect.addEventListener("change", syncAiModalFieldsForProvider);

  els.aiSettingsForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const p = els.aiProviderSelect.value;
    const payload = {
      provider: p,
      models: { [p]: els.aiModelInput.value.trim() },
      api_keys: els.aiApiKeyInput.value.trim() ? { [p]: els.aiApiKeyInput.value.trim() } : {},
      ollama_base_url: els.aiOllamaUrlInput.value.trim(),
      vision_enabled: els.aiVisionToggle.checked,
    };
    const resp = await fetch("/api/ai/settings", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!resp.ok) {
      showToast("Failed to save AI settings", "error");
      return;
    }
    cachedAiSettings = await resp.json();
    showToast(`Saved encrypted AI settings (${p})`, "success");
    closeAiModal();
  });

  els.testAiConnBtn.addEventListener("click", async () => {
    els.testAiConnBtn.disabled = true;
    if (els.aiTestResultBox) {
      els.aiTestResultBox.className = "inline-alert info";
      els.aiTestResultBox.textContent = "Testing connection...";
      els.aiTestResultBox.hidden = false;
    }
    try {
      const resp = await fetch("/api/ai/test", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          provider: els.aiProviderSelect.value,
          model: els.aiModelInput.value.trim() || null,
          api_key: els.aiApiKeyInput.value.trim() || null,
          ollama_base_url: els.aiOllamaUrlInput.value.trim() || null,
          vision_enabled: els.aiVisionToggle.checked,
        }),
      });
      const data = await resp.json();
      const msg = data.message || (resp.ok ? "Connection succeeded" : data.detail || `HTTP ${resp.status}`);
      const ok = Boolean(resp.ok && data.ok);
      if (els.aiTestResultBox) {
        els.aiTestResultBox.className = `inline-alert ${ok ? "success" : "error"}`;
        els.aiTestResultBox.textContent = `${ok ? "✅" : "❌"} ${msg}`;
        els.aiTestResultBox.hidden = false;
      }
      showToast(msg, ok ? "success" : "error");
    } catch (err) {
      if (els.aiTestResultBox) {
        els.aiTestResultBox.className = "inline-alert error";
        els.aiTestResultBox.textContent = `❌ ${err.message}`;
        els.aiTestResultBox.hidden = false;
      }
      showToast(err.message, "error");
    } finally {
      els.testAiConnBtn.disabled = false;
    }
  });

  els.refreshRecipesBtn.addEventListener("click", loadDomainRecipes);
  els.aiAnalyzeForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    els.aiAnalyzeBtn.disabled = true;
    const maxStepsVal = Math.max(1, Math.min(25, parseInt(els.aiMaxSteps?.value || "5", 10) || 5));
    const crawlModeVal = els.aiCrawlMode?.value || "pagination";
    els.aiPreviewContainer.innerHTML = `<div class="subtitle">Analyzing page(s) (mode: ${escapeHtml(crawlModeVal)}, max ${maxStepsVal} step(s))...</div>`;
    try {
      const resp = await fetch("/api/ai/analyze", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          urls: els.aiUrlsInput.value,
          prompt: els.aiPromptInput.value.trim(),
          site_key: els.aiSiteContextSelect.value || "auto",
          fetch_strategy: els.aiFetchStrategy.value || "auto",
          crawl_mode: crawlModeVal,
          max_steps: maxStepsVal,
          force_ai: els.aiForceFresh.checked,
        }),
      });
      const data = await resp.json();
      if (!resp.ok) throw new Error(data.detail || `HTTP ${resp.status}`);
      renderAiPreviewResults(data.results || []);
    } catch (err) {
      els.aiPreviewContainer.innerHTML = `<div class="inline-alert error"><strong>Analysis failed:</strong> ${escapeHtml(err.message)}</div>`;
      showToast(err.message, "error");
    } finally {
      els.aiAnalyzeBtn.disabled = false;
    }
  });

  // Custom Site Modal
  const closeModal = () => {
    els.customSiteModal.hidden = true;
  };
  els.closeCustomModalBtn.addEventListener("click", closeModal);
  els.cancelCustomModalBtn.addEventListener("click", closeModal);
  els.customSiteModal.addEventListener("click", (e) => {
    if (e.target === els.customSiteModal) closeModal();
  });
  if (els.csEngine && els.csCssField) {
    const syncCsCss = () => {
      els.csCssField.hidden = els.csEngine.value !== "css_regex";
    };
    els.csEngine.addEventListener("change", syncCsCss);
    syncCsCss();
  }
  els.customSiteForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const payload = {
      display_name: document.getElementById("csDisplayName").value.trim(),
      base_url: document.getElementById("csBaseUrl").value.trim(),
      default_engine: document.getElementById("csEngine").value,
      default_destination: document.getElementById("csDestination").value,
      request_delay_sec: Number(document.getElementById("csDelay").value || 1.5),
      icon: document.getElementById("csIcon").value.trim() || "🌐",
      css_selector: document.getElementById("csCss").value.trim(),
    };
    const resp = await fetch("/api/providers/custom", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await resp.json();
    if (!resp.ok) {
      showToast(data.detail || "Failed to add custom site", "error");
      return;
    }
    closeModal();
    els.customSiteForm.reset();
    if (els.csCssField && els.csEngine) {
      els.csCssField.hidden = els.csEngine.value !== "css_regex";
    }
    showToast(`Added custom site tab: ${data.provider.display_name}`, "success");
    await loadProviders();
    switchTab(`provider:${data.provider.site_key}`);
  });

  initHelpTooltips();

  document.addEventListener("keydown", (e) => {
    if (els.thumbLightboxModal && !els.thumbLightboxModal.hidden) {
      const editing = !els.editSetModal.hidden;
      if (e.key === "Tab") {
        const dialog = editing ? els.editSetModal : els.thumbLightboxModal;
        const controls = [...dialog.querySelectorAll("button, a[href], input, textarea, select")]
          .filter(el => el.tabIndex >= 0 && !el.disabled && el.getClientRects().length);
        const next = controls.indexOf(document.activeElement) + (e.shiftKey ? -1 : 1);
        e.preventDefault();
        controls[(next + controls.length) % controls.length]?.focus();
        return;
      }
      if (editing) {
        if (e.key === "Escape") closeEditSetModal();
        return;
      }
      if (e.key === "0") {
        _resetLightboxZoom();
        return;
      }
      if (e.key === "Home" || e.key === "End") {
        e.preventDefault();
        state.lightbox.index = e.key === "Home" ? 0 : state.lightbox.slides.length - 1;
        renderLightboxSlide();
        return;
      }
      if (e.target === els.lightboxScrub && e.key.startsWith("Arrow")) return;
      if (e.key === "Escape") {
        closeThumbLightbox();
        return;
      }
      if (e.key === "/") {
        e.preventDefault();
        return;
      }
      if (e.key === "ArrowLeft" && state.lightbox.slides.length > 1) {
        state.lightbox.index -= 1;
        renderLightboxSlide();
        return;
      }
      if (e.key === "ArrowRight" && state.lightbox.slides.length > 1) {
        state.lightbox.index += 1;
        renderLightboxSlide();
        return;
      }
      if ((e.key === "f" || e.key === "F") && state.lightbox.item) {
        toggleGroupFavorite(state.lightbox.item);
        return;
      }
      if (e.key === "+" || e.key === "=") {
        state.lightbox.zoom = Math.min(4, (state.lightbox.zoom || 1) + 0.5);
        _applyLightboxTransform();
        return;
      }
      if (e.key === "-") {
        state.lightbox.zoom = Math.max(1, (state.lightbox.zoom || 1) - 0.5);
        _applyLightboxTransform();
        return;
      }
    }
    if (e.key === "Escape") {
      hideHelpPopover();
      closeMaintenanceMenu();
      closeMobileSidebar();
      document.body.classList.remove("mobile-actions-open");
      if (els.mobileHeaderMoreBtn) els.mobileHeaderMoreBtn.setAttribute("aria-expanded", "false");
      if (els.diskArea) els.diskArea.classList.remove("is-open");
      if (els.diskPillBtn) els.diskPillBtn.setAttribute("aria-expanded", "false");
      closeMirrorModal();
      closeEditSetModal();
      closeBulkEditModal();
      closeDirectoryModal();
      closeAiOrganizerModal();
      closeChannelRulesModal();
      closeStorageHealthModal();
      closeAiModal();
      closeModal();
      closeThumbLightbox();
      return;
    }
    const activeEl = document.activeElement;
    const activeTag = activeEl ? activeEl.tagName : "";
    if (
      e.key === "/" &&
      activeTag !== "INPUT" &&
      activeTag !== "TEXTAREA" &&
      activeTag !== "SELECT" &&
      !(activeEl && activeEl.isContentEditable)
    ) {
      e.preventDefault();
      if (state.activeTab !== "archive") {
        switchTab("archive");
      }
      els.searchInput.focus();
    }
  });
}

async function init() {
  initThemeChooser();
  sourceSearch.addEventListener("input", filterSourceTabs);
  matchMedia("(max-width: 960px)").addEventListener("change", filterSourceTabs);
  for (const button of document.querySelectorAll("[data-job-lane]")) {
    button.addEventListener("click", () => {
      const lane = button.dataset.jobLane;
      state.jobLaneFilter = state.jobLaneFilter === lane ? "" : lane;
      renderJobsList();
    });
  }
  applyUiLayout(state.uiLayout, { persist: false });
  applySidebarCollapsed(state.sidebarCollapsed, { persist: false });
  applyGridDensity(state.gridDensity, { persist: false });
  restoreStateFromUrl();
  bindEvents();
  await Promise.all([
    loadSystemStatus(),
    loadTelemetry(),
    loadFacets(),
    loadSets(),
    loadProviders(),
    loadJobs(),
    loadHostedMedia(),
  ]);
  if (state.activeTab && state.activeTab !== "archive") {
    switchTab(state.activeTab, { syncUrl: false });
  }
  connectWebSocket();
  startWsWatchdog();
  startJobUiTimers();
}

document.addEventListener("DOMContentLoaded", init);
