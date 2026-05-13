const express = require('express');
const mysql = require('mysql'); // Change from mssql to mysql
const cors = require('cors');
const bodyParser = require('body-parser');
const compression = require('compression');
const nodemailer = require('nodemailer');
const https = require('https');
const XLSX = require('xlsx');
const path = require('path');
const dotenv = require('dotenv');

// Prefer Backend/.env, fallback to project-root .env
dotenv.config({ path: path.resolve(__dirname, '.env') });
dotenv.config({ path: path.resolve(__dirname, '..', '.env') });

const app = express();
const port = process.env.PORT || 3000;

const apiRoutes = express.Router();

const bodyLimit = process.env.BODY_LIMIT || '2mb';
const verboseLoggingEnabled = String(process.env.ENABLE_VERBOSE_LOGS || 'false').toLowerCase() === 'true';
const whatsappSendDebugEnabled = String(process.env.WHATSAPP_SEND_DEBUG || 'false').toLowerCase() === 'true';
const noisyLogPrefixes = [
  'Body received:',
  'Update body received:',
  'Contract body received:',
  'ManualTx body received:',
  'Hit Stocks - ',
  'Stock Comparison Report - Params:',
  'Date range:',
  'Filtering by site:',
  'Final query:',
  'Query params:',
  'Query executed. Transactions retrieved:',
  'No transactions found for the given criteria',
  'Query was:',
  'Params were:',
  'Sample transaction:',
  'Processing transaction:'
];

if (!verboseLoggingEnabled) {
  const originalConsoleLog = console.log.bind(console);
  console.log = (...args) => {
    const firstArg = typeof args[0] === 'string' ? args[0] : '';
    const isNoisy = noisyLogPrefixes.some((prefix) => firstArg.startsWith(prefix));
    if (!isNoisy) {
      originalConsoleLog(...args);
    }
  };
}

app.set('trust proxy', true);
app.use(compression());
app.use(bodyParser.json({ limit: bodyLimit }));
app.use(bodyParser.urlencoded({ extended: true, limit: bodyLimit }));
app.use(cors({ origin: '*' }));

const apiRateLimitMap = new Map();
const apiRateLimitWindowMs = Number(process.env.API_RATE_LIMIT_WINDOW_MS || 60 * 1000);
const apiRateLimit = Number(process.env.API_RATE_LIMIT || 240);

apiRoutes.use((req, res, next) => {
  if (apiRateLimit <= 0 || req.method === 'OPTIONS') {
    return next();
  }

  const now = Date.now();
  const clientIp = req.ip || req.headers['x-forwarded-for'] || req.connection.remoteAddress || 'unknown';
  const timestamps = (apiRateLimitMap.get(clientIp) || []).filter((ts) => now - ts < apiRateLimitWindowMs);

  if (timestamps.length >= apiRateLimit) {
    res.setHeader('Retry-After', String(Math.ceil(apiRateLimitWindowMs / 1000)));
    return res.status(429).json({ error: 'Too many requests. Please try again later.' });
  }

  timestamps.push(now);
  apiRateLimitMap.set(clientIp, timestamps);
  return next();
});

const referenceDataCacheSeconds = Number(process.env.REFERENCE_CACHE_SECONDS || 60);
const referenceDataCacheRoutes = new Set([
  '/customers',
  '/suppliers',
  '/products',
  '/hauliers',
  '/sites',
  '/stockcategories'
]);

const dashboardAutoEmailCheckIntervalMs = Number(process.env.DASHBOARD_AUTO_EMAIL_CHECK_MS || 60 * 1000);
const dashboardSchedulerEnabled = String(process.env.ENABLE_SCHEDULER || 'true').toLowerCase() === 'true';
let dashboardAutoEmailTimer = null;
let dashboardAutoEmailInFlight = false;
const dashboardAutoWhatsappClaimCooldownMinutes = 5;
const dashboardSummaryCacheTtlMs = Number(process.env.DASHBOARD_SUMMARY_CACHE_MS || 45 * 1000);
let dashboardSummaryCache = {
  expiresAt: 0,
  data: null,
  inFlightPromise: null
};

const dbConfig = {
  connectionLimit: Number(process.env.DB_CONNECTION_LIMIT || 10),
  host: process.env.DB_HOST,
  user: process.env.DB_USER,
  password: process.env.DB_PASSWORD,
  database: process.env.DB_NAME,
  port: Number(process.env.DB_PORT || 3306)
};

const requiredDbEnvVars = ['DB_HOST', 'DB_USER', 'DB_PASSWORD', 'DB_NAME'];
const missingDbEnvVars = requiredDbEnvVars.filter((name) => !process.env[name]);

if (missingDbEnvVars.length > 0) {
  console.error(`Missing required DB environment variables: ${missingDbEnvVars.join(', ')}`);
  process.exit(1);
}

function invalidateDashboardSummaryCache() {
  dashboardSummaryCache.expiresAt = 0;
  dashboardSummaryCache.data = null;
}

apiRoutes.use((req, res, next) => {
  if (req.method !== 'GET') {
    return next();
  }

  const routePath = req.path.toLowerCase();
  if (routePath.endsWith('/sync')) {
    res.setHeader('Cache-Control', 'no-store');
    return next();
  }

  if (referenceDataCacheSeconds > 0 && referenceDataCacheRoutes.has(routePath)) {
    res.setHeader(
      'Cache-Control',
      `public, max-age=${referenceDataCacheSeconds}, stale-while-revalidate=${referenceDataCacheSeconds}`
    );
  }

  return next();
});

app.use('/NationalAsphalt', apiRoutes);
app.use('/NATAS-DEMO', apiRoutes); // Keep DEMO alias

// Health check monitoring
let dbReady = false;
let lastDbError = null;
let eventLoopLagMs = 0;

// Monitor event loop lag
const eventLoopMonitorInterval = 1000; // Check every 1 second
let lastCheck = performance.now();
setInterval(() => {
  const now = performance.now();
  const lag = now - lastCheck - eventLoopMonitorInterval;
  eventLoopLagMs = Math.max(0, lag); // Don't report negative lag
  lastCheck = now;
}, eventLoopMonitorInterval);

// MySQL Database configuration
const db = mysql.createPool(dbConfig);


// Connect to the MySQL database
db.query('SELECT 1', (err) => {
    if (err) {
    console.error('Database connection failed during startup:', err.code, err.sqlMessage);
    dbReady = false;
        lastDbError = `${err.code || 'DB_ERROR'}: ${err.sqlMessage || err.message}`;
    console.warn('Continuing startup in degraded mode. Health checks will report database issues until recovery.');
    } else {
        dbReady = true;
        lastDbError = null;
        console.log('Connected to NATAS Database');
    console.log('Database connection healthy at startup.');
    }

  startDashboardAutoEmailScheduler();
});

function dbQuery(query, params = []) {
  return new Promise((resolve, reject) => {
    db.query(query, params, (err, results) => {
      if (err) {
        reject(err);
        return;
      }
      resolve(results);
    });
  });
}

async function withDbAdvisoryLock(lockName, timeoutSeconds, work) {
  const lockRows = await dbQuery('SELECT GET_LOCK(?, ?) AS acquired', [lockName, timeoutSeconds]);
  const acquired = Number(lockRows && lockRows[0] && lockRows[0].acquired) === 1;

  if (!acquired) {
    return { acquired: false, skipped: true };
  }

  try {
    const value = await work();
    return { acquired: true, skipped: false, value };
  } finally {
    try {
      await dbQuery('SELECT RELEASE_LOCK(?)', [lockName]);
    } catch (releaseError) {
      console.error(`Failed to release DB advisory lock ${lockName}:`, releaseError);
    }
  }
}

//********************** */
//*** LOGGING SYSTEM *** */
//********************** */

// Helper function to write log entries
function writeLog(operator, action, callback) {
  const logTime = new Date();
  const insertLogQuery = `
    INSERT INTO tblLog (Log_Time, Log_Operator, Log_Action)
    VALUES (?, ?, ?)
  `;
  
  db.query(insertLogQuery, [logTime, operator, action], (err, result) => {
    if (err) {
      console.error('Error writing log:', err);
      if (callback) callback(err, null);
    } else {
      console.log(`Log written: ${operator} - ${action}`);
      if (callback) callback(null, result);
    }
  });
}

function escapeHtml(value) {
  return String(value || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function formatTonnageForEmail(value) {
  return Number(value || 0).toLocaleString('en-US', { maximumFractionDigits: 1 });
}

function buildDashboardExcelContent(siteData, totals, reportDate, exportedAt) {
  const todayTotal = totals && totals.today != null ? totals.today : 0;
  const monthTotal = totals && totals.month != null ? totals.month : 0;
  const yearTotal = totals && totals.year != null ? totals.year : 0;

  return (
    `<table border="1" style="border-collapse: collapse;">` +
    `<colgroup><col style="width: 260px;"><col style="width: 120px;"><col style="width: 140px;"><col style="width: 140px;"><col style="width: 40px;"></colgroup>` +
    `<tr><td colspan="5"><b>Klerkscale - Quick-View Dashboard Site Performance - ${escapeHtml(reportDate)}</b></td></tr>` +
    `<tr><td colspan="5">Exported: ${escapeHtml(exportedAt)}</td></tr>` +
    `<tr><td><b>Site Name</b></td><td style="text-align:right;"><b>Today</b></td><td style="text-align:right;"><b>Month-to-Date</b></td><td style="text-align:right;"><b>Year-to-Date</b></td><td style="text-align:center;"><b>t</b></td></tr>` +
    `${siteData.map((row) => `
      <tr>
        <td>${escapeHtml(row.site)}</td>
        <td style="text-align:right;">${formatTonnageForEmail(row.todayTonnage)}</td>
        <td style="text-align:right;">${formatTonnageForEmail(row.monthTonnage)}</td>
        <td style="text-align:right;">${formatTonnageForEmail(row.yearTonnage)}</td>
        <td style="text-align:center;">t</td>
      </tr>
    `).join('')}` +
    `<tr><td><b>TOTAL</b></td><td style="text-align:right;"><b>${formatTonnageForEmail(todayTotal)}</b></td><td style="text-align:right;"><b>${formatTonnageForEmail(monthTotal)}</b></td><td style="text-align:right;"><b>${formatTonnageForEmail(yearTotal)}</b></td><td style="text-align:center;"><b>t</b></td></tr>` +
    `</table>`
  );
}

function buildDashboardWorkbookBuffer(siteData, totals, reportDate, exportedAt) {
  const todayTotal = totals && totals.today != null ? totals.today : 0;
  const monthTotal = totals && totals.month != null ? totals.month : 0;
  const yearTotal = totals && totals.year != null ? totals.year : 0;

  const sheetRows = [
    [`Klerkscale - Quick-View Dashboard Site Performance - ${reportDate}`, '', '', '', ''],
    [`Exported: ${exportedAt}`, '', '', '', ''],
    ['Site Name', 'Today', 'Month-to-Date', 'Year-to-Date', 't'],
    ...siteData.map((row) => [
      row.site || '',
      Number(row.todayTonnage || 0),
      Number(row.monthTonnage || 0),
      Number(row.yearTonnage || 0),
      't'
    ]),
    ['TOTAL', Number(todayTotal || 0), Number(monthTotal || 0), Number(yearTotal || 0), 't']
  ];

  const worksheet = XLSX.utils.aoa_to_sheet(sheetRows);
  worksheet['!cols'] = [
    { wch: 30 },
    { wch: 14 },
    { wch: 18 },
    { wch: 16 },
    { wch: 6 }
  ];

  // Format numeric columns with one decimal place
  for (let row = 4; row <= 3 + siteData.length + 1; row++) {
    ['B', 'C', 'D'].forEach((col) => {
      const cellRef = `${col}${row}`;
      if (worksheet[cellRef] && typeof worksheet[cellRef].v === 'number') {
        worksheet[cellRef].z = '#,##0.0';
      }
    });
  }

  const workbook = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(workbook, worksheet, 'Site Performance');

  return XLSX.write(workbook, { type: 'buffer', bookType: 'xlsx' });
}

function parseEmailList(input) {
  if (Array.isArray(input)) {
    return input
      .map((value) => String(value || '').trim())
      .filter((value) => value.length > 0);
  }

  if (typeof input === 'string') {
    return input
      .split(/[\n,;]+/)
      .map((value) => value.trim())
      .filter((value) => value.length > 0);
  }

  return [];
}

function isValidEmail(value) {
  return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(String(value || '').trim());
}

function normalizeEmailList(input) {
  const deduped = [];
  const seen = new Set();
  parseEmailList(input).forEach((email) => {
    const lower = email.toLowerCase();
    if (!seen.has(lower)) {
      seen.add(lower);
      deduped.push(email);
    }
  });
  return deduped;
}

function parseWhatsappList(input) {
  if (Array.isArray(input)) {
    return input
      .map((value) => String(value || '').trim())
      .filter((value) => value.length > 0);
  }

  if (typeof input === 'string') {
    return input
      .split(/[\n,;]+/)
      .map((value) => value.trim())
      .filter((value) => value.length > 0);
  }

  return [];
}

function normalizeWhatsappList(input) {
  const deduped = [];
  const seen = new Set();
  parseWhatsappList(input).forEach((number) => {
    const normalized = String(number).replace(/\s+/g, '');
    const key = normalized.replace(/^\+/, '');
    if (!seen.has(key)) {
      seen.add(key);
      deduped.push(normalized);
    }
  });
  return deduped;
}

function getSmtpConfig() {
  const smtpHost = process.env.SMTP_HOST;
  const smtpPort = Number(process.env.SMTP_PORT || 587);
  const smtpSecure = String(process.env.SMTP_SECURE || 'false').toLowerCase() === 'true';
  const smtpUser = process.env.SMTP_USER;
  const smtpPass = process.env.SMTP_PASS;
  const smtpFrom = process.env.SMTP_FROM || smtpUser;
  const smtpConnectionTimeoutMs = Number(process.env.SMTP_CONNECTION_TIMEOUT_MS || 15000);
  const smtpGreetingTimeoutMs = Number(process.env.SMTP_GREETING_TIMEOUT_MS || 10000);
  const smtpSocketTimeoutMs = Number(process.env.SMTP_SOCKET_TIMEOUT_MS || 30000);

  if (!smtpHost || !smtpUser || !smtpPass || !smtpFrom) {
    return null;
  }

  return {
    smtpHost,
    smtpPort,
    smtpSecure,
    smtpUser,
    smtpPass,
    smtpFrom,
    smtpConnectionTimeoutMs,
    smtpGreetingTimeoutMs,
    smtpSocketTimeoutMs
  };
}

function pad2(value) {
  return String(value).padStart(2, '0');
}

function normalizeScheduleTime(value) {
  const raw = String(value || '').trim();
  const match = /^([01]\d|2[0-3]):([0-5]\d)(?::[0-5]\d)?$/.exec(raw);
  if (!match) {
    return null;
  }
  return `${match[1]}:${match[2]}`;
}

function formatDateForSql(date) {
  return `${date.getFullYear()}/${pad2(date.getMonth() + 1)}/${pad2(date.getDate())} ${pad2(date.getHours())}:${pad2(date.getMinutes())}:${pad2(date.getSeconds())}`;
}

function toLocalDateKey(date) {
  return `${date.getFullYear()}-${pad2(date.getMonth() + 1)}-${pad2(date.getDate())}`;
}

function getBusinessNow() {
  return new Date(new Date().toLocaleString('en-US', { timeZone: 'Africa/Johannesburg' }));
}

function getFinancialYearRange(referenceDate = new Date()) {
  const financialYearStartYear = referenceDate.getMonth() >= 2 ? referenceDate.getFullYear() : referenceDate.getFullYear() - 1;

  return {
    fyStartYear: financialYearStartYear,
    start: new Date(financialYearStartYear, 2, 1, 0, 0, 0),
    end: new Date(financialYearStartYear + 1, 2, 0, 23, 59, 59)
  };
}

function roundTo(value, decimals) {
  const factor = Math.pow(10, decimals);
  return Math.round(Number(value || 0) * factor) / factor;
}

const dashboardExcludedRecipeKeywords = ['emulsion', 'cold mix', 'coldmix'];

function isExcludedDashboardRecipeTransaction(txn) {
  const productText = String(txn.tr_Prod || '').trim().toLowerCase();
  return dashboardExcludedRecipeKeywords.some(
    (keyword) => productText.includes(keyword)
  );
}

async function getTransactionsForRange(startDate, endDate) {
  const query = `
    SELECT t.* FROM tblTransaction t
    LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
    WHERE t.tr_Sdate BETWEEN ? AND ?
      AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
    ORDER BY t.tr_ID ASC
  `;

  const results = await dbQuery(query, [formatDateForSql(startDate), formatDateForSql(endDate)]);
  return (results || []).filter((txn) => {
    if (String(txn.tr_Type || '').trim().toLowerCase() === 'raw materials') {
      return false;
    }

    if (isExcludedDashboardRecipeTransaction(txn)) {
      return false;
    }

    return true;
  });
}

async function getAllActiveSiteNames() {
  const sites = await dbQuery(
    `
      SELECT Site_Name
      FROM tblSites
      WHERE Site_Name IS NOT NULL
        AND TRIM(Site_Name) <> ''
        AND (Site_Archived = 0 OR Site_Archived IS NULL)
    `
  );

  return (sites || [])
    .map((row) => String(row.Site_Name || '').trim())
    .filter((name) => name.length > 0);
}

function buildSiteDataFromRanges(todayData, monthData, yearData, masterSiteNames = []) {
  const siteSet = new Set();
  [...todayData, ...monthData, ...yearData].forEach((txn) => {
    const site = String(txn.tr_SiteID || '').trim();
    if (site) {
      siteSet.add(site);
    }
  });

  (masterSiteNames || []).forEach((site) => {
    const normalized = String(site || '').trim();
    if (normalized) {
      siteSet.add(normalized);
    }
  });

  const siteData = Array.from(siteSet).map((site) => {
    const siteToday = todayData.filter((txn) => String(txn.tr_SiteID || '').trim() === site);
    const siteMonth = monthData.filter((txn) => String(txn.tr_SiteID || '').trim() === site);
    const siteYear = yearData.filter((txn) => String(txn.tr_SiteID || '').trim() === site);

    const todayTonnage = roundTo(siteToday.reduce((sum, txn) => sum + ((Number(txn.tr_Nett || 0) + Number(txn.tr_Tnett || 0)) / 1000), 0), 2);
    const monthTonnage = roundTo(siteMonth.reduce((sum, txn) => sum + ((Number(txn.tr_Nett || 0) + Number(txn.tr_Tnett || 0)) / 1000), 0), 2);
    const rawYearTonnage = roundTo(siteYear.reduce((sum, txn) => sum + ((Number(txn.tr_Nett || 0) + Number(txn.tr_Tnett || 0)) / 1000), 0), 2);

    return {
      site,
      todayTonnage,
      monthTonnage,
      rawYearTonnage,
      yearTonnage: rawYearTonnage
    };
  });

  siteData.sort((a, b) => a.site.localeCompare(b.site));
  return siteData;
}

async function applyYtdAdjustments(siteData, fyStartYear) {
  if (!siteData || siteData.length === 0) {
    return siteData;
  }

  const adjustmentQuery = `
    SELECT site_name, adjusted_ytd_tons, raw_ytd_at_adjustment
    FROM tblDashboardYtdAdjustments
    WHERE fy_start_year = ?
  `;

  const adjustments = await dbQuery(adjustmentQuery, [fyStartYear]);
  const map = new Map();

  (adjustments || []).forEach((row) => {
    map.set(String(row.site_name || '').trim(), {
      adjustedYtdTons: Number(row.adjusted_ytd_tons || 0),
      rawYtdAtAdjustment: row.raw_ytd_at_adjustment == null ? null : Number(row.raw_ytd_at_adjustment)
    });
  });

  siteData.forEach((row) => {
    const adjustment = map.get(row.site);
    if (!adjustment) {
      row.yearTonnage = row.rawYearTonnage;
      row.hasYtdAdjustment = false;
      return;
    }

    if (adjustment.rawYtdAtAdjustment != null && Number.isFinite(adjustment.rawYtdAtAdjustment)) {
      const deltaSinceAdjustment = row.rawYearTonnage - adjustment.rawYtdAtAdjustment;
      row.yearTonnage = roundTo(adjustment.adjustedYtdTons + deltaSinceAdjustment, 1);
      row.hasYtdAdjustment = true;
      return;
    }

    row.yearTonnage = roundTo(adjustment.adjustedYtdTons, 1);
    row.hasYtdAdjustment = true;
  });

  return siteData;
}

async function buildDashboardReportData(referenceDate = new Date()) {
  const now = new Date(referenceDate);
  const todayStart = new Date(now.getFullYear(), now.getMonth(), now.getDate(), 0, 0, 0);
  const monthStart = new Date(now.getFullYear(), now.getMonth(), 1, 0, 0, 0);
  const monthEnd = new Date(now.getFullYear(), now.getMonth() + 1, 0, 23, 59, 59);
  const financialYear = getFinancialYearRange(now);

  const [todayData, monthData, yearData, allSiteNames] = await Promise.all([
    getTransactionsForRange(todayStart, now),
    getTransactionsForRange(monthStart, monthEnd),
    getTransactionsForRange(financialYear.start, financialYear.end),
    getAllActiveSiteNames()
  ]);

  const siteData = await applyYtdAdjustments(
    buildSiteDataFromRanges(todayData, monthData, yearData, allSiteNames),
    financialYear.fyStartYear
  );

  return {
    siteData,
    totals: {
      today: roundTo(siteData.reduce((sum, row) => sum + Number(row.todayTonnage || 0), 0), 2),
      month: roundTo(siteData.reduce((sum, row) => sum + Number(row.monthTonnage || 0), 0), 2),
      year: roundTo(siteData.reduce((sum, row) => sum + Number(row.yearTonnage || 0), 0), 1)
    }
  };
}

async function getCachedDashboardReportData(forceRefresh = false) {
  const now = Date.now();

  if (!forceRefresh && dashboardSummaryCache.data && now < dashboardSummaryCache.expiresAt) {
    return dashboardSummaryCache.data;
  }

  if (!forceRefresh && dashboardSummaryCache.inFlightPromise) {
    return dashboardSummaryCache.inFlightPromise;
  }

  dashboardSummaryCache.inFlightPromise = buildDashboardReportData()
    .then((reportData) => {
      dashboardSummaryCache.data = reportData;
      dashboardSummaryCache.expiresAt = Date.now() + Math.max(0, dashboardSummaryCacheTtlMs);
      dashboardSummaryCache.inFlightPromise = null;
      return reportData;
    })
    .catch((error) => {
      dashboardSummaryCache.inFlightPromise = null;
      throw error;
    });

  return dashboardSummaryCache.inFlightPromise;
}

async function sendDashboardSitePerformanceEmail({ to, subject, siteData, totals }) {
  const smtpConfig = getSmtpConfig();
  if (!smtpConfig) {
    const error = new Error('SMTP is not configured. Set SMTP_HOST, SMTP_PORT, SMTP_SECURE, SMTP_USER, SMTP_PASS, and SMTP_FROM on the server.');
    error.statusCode = 500;
    throw error;
  }

  const recipients = normalizeEmailList(to);
  if (recipients.length === 0) {
    const error = new Error('At least one recipient email address is required.');
    error.statusCode = 400;
    throw error;
  }

  const invalidEmails = recipients.filter((email) => !isValidEmail(email));
  if (invalidEmails.length > 0) {
    const error = new Error(`Invalid recipient email(s): ${invalidEmails.join(', ')}`);
    error.statusCode = 400;
    throw error;
  }

  if (!Array.isArray(siteData) || siteData.length === 0) {
    const error = new Error('No site data provided for email report.');
    error.statusCode = 400;
    throw error;
  }

  const transporter = nodemailer.createTransport({
    host: smtpConfig.smtpHost,
    port: smtpConfig.smtpPort,
    secure: smtpConfig.smtpSecure,
    connectionTimeout: smtpConfig.smtpConnectionTimeoutMs,
    greetingTimeout: smtpConfig.smtpGreetingTimeoutMs,
    socketTimeout: smtpConfig.smtpSocketTimeoutMs,
    auth: {
      user: smtpConfig.smtpUser,
      pass: smtpConfig.smtpPass
    }
  });

  const rowsHtml = siteData.map((row) => {
    return `
      <tr>
        <td>${escapeHtml(row.site)}</td>
        <td style="text-align:right;">${formatTonnageForEmail(row.todayTonnage)}</td>
        <td style="text-align:right;">${formatTonnageForEmail(row.monthTonnage)}</td>
        <td style="text-align:right;">${formatTonnageForEmail(row.yearTonnage)}</td>
        <td style="text-align:center;">t</td>
      </tr>
    `;
  }).join('');

  const todayTotal = totals && totals.today != null ? totals.today : 0;
  const monthTotal = totals && totals.month != null ? totals.month : 0;
  const yearTotal = totals && totals.year != null ? totals.year : 0;
  const reportDate = new Date().toLocaleDateString();
  const fileDate = new Date().toISOString().split('T')[0];

  const html = `
    <h3>Quick-View Dashboard Site Performance</h3>
    <p>The Excel report is attached to this email.</p>
    <p><strong>Generated:</strong> ${escapeHtml(new Date().toLocaleString())}</p>
    <table border="1" cellpadding="6" cellspacing="0" style="border-collapse: collapse;">
      <thead>
        <tr>
          <th>Site Name</th>
          <th>Today (t)</th>
          <th>Month-to-Date (t)</th>
          <th>Year-to-Date (t)</th>
          <th>Unit</th>
        </tr>
      </thead>
      <tbody>
        ${rowsHtml}
        <tr>
          <td><strong>TOTAL</strong></td>
          <td style="text-align:right;"><strong>${formatTonnageForEmail(todayTotal)}</strong></td>
          <td style="text-align:right;"><strong>${formatTonnageForEmail(monthTotal)}</strong></td>
          <td style="text-align:right;"><strong>${formatTonnageForEmail(yearTotal)}</strong></td>
          <td style="text-align:center;"><strong>t</strong></td>
        </tr>
      </tbody>
    </table>
  `;

  const excelContent = buildDashboardExcelContent(
    siteData,
    { today: todayTotal, month: monthTotal, year: yearTotal },
    reportDate,
    new Date().toLocaleString()
  );

  await transporter.sendMail({
    from: smtpConfig.smtpFrom,
    to: recipients.join(', '),
    subject: subject || 'Dashboard Site Performance Report',
    html,
    attachments: [
      {
        filename: `Klerkscale_quick_view_dashboard_site_performance_${fileDate}.xls`,
        content: excelContent,
        contentType: 'application/vnd.ms-excel;charset=utf-8;'
      }
    ]
  });
}

async function loadDashboardEmailSettings() {
  // tblStockDashboardSnapshot — used by the Stock Dashboard carry-over feature
  await dbQuery(`
    CREATE TABLE IF NOT EXISTS tblStockDashboardSnapshot (
      id INT AUTO_INCREMENT PRIMARY KEY,
      period VARCHAR(7) NOT NULL,
      site VARCHAR(100) NOT NULL DEFAULT '',
      category_id INT NOT NULL DEFAULT -1,
      opening_stock DECIMAL(12,3) NOT NULL DEFAULT 0,
      closing_stock DECIMAL(12,3) NOT NULL DEFAULT 0,
      last_modified DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      UNIQUE KEY uq_snapshot (period, site, category_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
  `);

  await dbQuery(`
    CREATE TABLE IF NOT EXISTS tblDashboardEmailSettings (
      singleton_id TINYINT NOT NULL PRIMARY KEY,
      auto_email_enabled TINYINT(1) NOT NULL DEFAULT 0,
      auto_whatsapp_enabled TINYINT(1) NOT NULL DEFAULT 0,
      auto_email_time VARCHAR(5) NOT NULL DEFAULT '07:00',
      recipient_emails TEXT NULL,
      recipient_whatsapp_numbers TEXT NULL,
      last_sent_local_date VARCHAR(10) NULL,
      last_whatsapp_sent_local_date VARCHAR(10) NULL,
      last_whatsapp_schedule_time VARCHAR(5) NULL,
      last_whatsapp_send_attempt_time DATETIME NULL,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
  `);

  await dbQuery(
    `
      ALTER TABLE tblDashboardEmailSettings
      ADD COLUMN IF NOT EXISTS recipient_whatsapp_numbers TEXT NULL
    `
  );

  await dbQuery(
    `
      ALTER TABLE tblDashboardEmailSettings
      ADD COLUMN IF NOT EXISTS auto_whatsapp_enabled TINYINT(1) NOT NULL DEFAULT 0
    `
  );

  await dbQuery(
    `
      ALTER TABLE tblDashboardEmailSettings
      ADD COLUMN IF NOT EXISTS last_whatsapp_sent_local_date VARCHAR(10) NULL
    `
  );

  await dbQuery(
    `
      ALTER TABLE tblDashboardEmailSettings
      ADD COLUMN IF NOT EXISTS last_whatsapp_schedule_time VARCHAR(5) NULL
    `
  );

  await dbQuery(
    `
      ALTER TABLE tblDashboardEmailSettings
      ADD COLUMN IF NOT EXISTS last_whatsapp_send_attempt_time DATETIME NULL
    `
  );

  await dbQuery(
    `
      INSERT INTO tblDashboardEmailSettings (
        singleton_id,
        auto_email_enabled,
        auto_whatsapp_enabled,
        auto_email_time,
        recipient_emails,
        recipient_whatsapp_numbers
      )
      VALUES (1, 0, 0, '07:00', '', '')
      ON DUPLICATE KEY UPDATE singleton_id = singleton_id
    `
  );

  const rows = await dbQuery(
    `
      SELECT singleton_id, auto_email_enabled, auto_whatsapp_enabled, auto_email_time, recipient_emails, recipient_whatsapp_numbers, last_sent_local_date, last_whatsapp_sent_local_date, last_whatsapp_schedule_time, last_whatsapp_send_attempt_time
      FROM tblDashboardEmailSettings
      WHERE singleton_id = 1
      LIMIT 1
    `
  );

  const row = (rows && rows[0]) || {
    auto_email_enabled: 0,
    auto_whatsapp_enabled: 0,
    auto_email_time: '07:00',
    recipient_emails: '',
    recipient_whatsapp_numbers: '',
    last_sent_local_date: null,
    last_whatsapp_sent_local_date: null,
    last_whatsapp_schedule_time: null,
    last_whatsapp_send_attempt_time: null
  };

  return {
    enabled: Number(row.auto_email_enabled || 0) === 1,
    whatsappEnabled: Number(row.auto_whatsapp_enabled || 0) === 1,
    time: normalizeScheduleTime(row.auto_email_time || '') || '07:00',
    emails: normalizeEmailList(row.recipient_emails || ''),
    whatsappNumbers: normalizeWhatsappList(row.recipient_whatsapp_numbers || ''),
    lastSentLocalDate: row.last_sent_local_date ? String(row.last_sent_local_date) : null,
    lastWhatsappSentLocalDate: row.last_whatsapp_sent_local_date ? String(row.last_whatsapp_sent_local_date) : null,
    lastWhatsappScheduleTime: normalizeScheduleTime(row.last_whatsapp_schedule_time || ''),
    lastWhatsappSendAttemptTime: row.last_whatsapp_send_attempt_time ? new Date(row.last_whatsapp_send_attempt_time) : null
  };
}

async function checkAndSendDashboardAutoEmail() {
  if (dashboardAutoEmailInFlight) {
    return;
  }

  dashboardAutoEmailInFlight = true;
  try {
    const settings = await loadDashboardEmailSettings();
    if (!settings.enabled && !settings.whatsappEnabled) {
      return;
    }

    const normalizedConfiguredTime = normalizeScheduleTime(settings.time || '');
    if (!normalizedConfiguredTime) {
      console.warn('Skipping dashboard auto-email: invalid configured time format.');
      return;
    }

    const now = getBusinessNow();
    const todayKey = toLocalDateKey(now);

    const currentMinutes = now.getHours() * 60 + now.getMinutes();

    const configuredHour = Number(normalizedConfiguredTime.slice(0, 2));
    const configuredMinute = Number(normalizedConfiguredTime.slice(3, 5));
    const emailTargetMinutes = (configuredHour * 60) + configuredMinute;
    const configuredWhatsappTime = normalizedConfiguredTime;
    const whatsappTargetMinutes = emailTargetMinutes;
    const persistedWhatsappScheduleTime = normalizeScheduleTime(settings.lastWhatsappScheduleTime || '');

    if (settings.whatsappEnabled && persistedWhatsappScheduleTime !== configuredWhatsappTime) {
      const whatsappScheduleResetResult = await dbQuery(
        `
          UPDATE tblDashboardEmailSettings
          SET last_whatsapp_send_attempt_time = NULL,
              last_whatsapp_sent_local_date = NULL,
              last_whatsapp_schedule_time = ?,
              updated_at = NOW()
          WHERE singleton_id = 1
            AND IFNULL(LEFT(CAST(last_whatsapp_schedule_time AS CHAR), 5), '') <> ?
        `,
        [configuredWhatsappTime, configuredWhatsappTime]
      );

      if (Number(whatsappScheduleResetResult?.affectedRows || 0) > 0) {
        settings.lastWhatsappSendAttemptTime = null;
        settings.lastWhatsappScheduleTime = configuredWhatsappTime;
        console.log(`Dashboard auto-WhatsApp updated to new send time ${configuredWhatsappTime}; ready for new send.`);
      }
    }

    const shouldSendEmail =
      settings.enabled &&
      settings.emails &&
      settings.emails.length > 0 &&
      settings.lastSentLocalDate !== todayKey &&
      currentMinutes >= emailTargetMinutes;

    let shouldSendWhatsapp =
      settings.whatsappEnabled &&
      settings.whatsappNumbers &&
      settings.whatsappNumbers.length > 0 &&
      settings.lastWhatsappSentLocalDate !== todayKey &&
      currentMinutes >= whatsappTargetMinutes;

    if (!shouldSendEmail && !shouldSendWhatsapp) {
      return;
    }

    const reportData = await buildDashboardReportData(now);
    if (!reportData.siteData || reportData.siteData.length === 0) {
      console.warn('Skipping automatic dashboard report: no site data available.');
      return;
    }

    if (shouldSendEmail) {
      try {
        await sendDashboardSitePerformanceEmail({
          to: settings.emails,
          subject: `Klerkscale - Quick-View Dashboard Site Performance - ${now.toLocaleDateString()}`,
          siteData: reportData.siteData,
          totals: reportData.totals
        });

        await dbQuery(
          `
            UPDATE tblDashboardEmailSettings
            SET last_sent_local_date = ?, updated_at = NOW()
            WHERE singleton_id = 1
          `,
          [todayKey]
        );

        console.log(`Dashboard auto-email sent to ${settings.emails.join(', ')}`);
      } catch (emailError) {
        console.error('Dashboard auto-email failed (WhatsApp will still be attempted):', emailError);
      }
    }

    if (shouldSendWhatsapp) {
      let claimedWhatsappSend = false;
      try {
        const lockName = `dashboard_auto_whatsapp_${todayKey}_${configuredWhatsappTime}`;
        const lockResult = await withDbAdvisoryLock(lockName, 0, async () => {
          // Claim auto-WhatsApp send atomically: one successful send per day and schedule.
          const whatsappClaimResult = await dbQuery(
            `
              UPDATE tblDashboardEmailSettings
              SET last_whatsapp_send_attempt_time = NOW(), updated_at = NOW()
              WHERE singleton_id = 1
                AND auto_whatsapp_enabled = 1
                AND (last_whatsapp_sent_local_date IS NULL OR last_whatsapp_sent_local_date <> ?)
                AND (
                  last_whatsapp_send_attempt_time IS NULL
                  OR TIMESTAMPDIFF(MINUTE, last_whatsapp_send_attempt_time, NOW()) >= ?
                )
            `,
            [todayKey, dashboardAutoWhatsappClaimCooldownMinutes]
          );

          claimedWhatsappSend = Number(whatsappClaimResult?.affectedRows || 0) > 0;
          if (!claimedWhatsappSend) {
            return;
          }

          await sendDashboardSitePerformanceWhatsapp({
            numbers: settings.whatsappNumbers,
            siteData: reportData.siteData,
            totals: reportData.totals
          });

          await dbQuery(
            `
              UPDATE tblDashboardEmailSettings
              SET last_whatsapp_sent_local_date = ?,
                  last_whatsapp_schedule_time = ?,
                  updated_at = NOW()
              WHERE singleton_id = 1
            `,
            [todayKey, configuredWhatsappTime]
          );
        });

        if (lockResult.skipped) {
          console.log('Skipping dashboard auto-WhatsApp: advisory lock is held by another instance.');
          return;
        }

        if (!claimedWhatsappSend) {
          console.log('Skipping dashboard auto-WhatsApp: already sent/claimed by another instance.');
          return;
        }

        console.log(`Dashboard auto-WhatsApp sent to ${settings.whatsappNumbers.join(', ')}`);
      } catch (whatsappError) {
        if (claimedWhatsappSend) {
          try {
            await dbQuery(
              `
                UPDATE tblDashboardEmailSettings
                SET last_whatsapp_send_attempt_time = NULL,
                    updated_at = NOW()
                WHERE singleton_id = 1
              `,
              []
            );
          } catch (rollbackError) {
            console.error('Failed to reset auto-WhatsApp send marker after send failure:', rollbackError);
          }
        }
        console.error('Dashboard auto-WhatsApp failed:', whatsappError);
      }
    }
  } catch (error) {
    console.error('Dashboard auto-email check failed:', error);
  } finally {
    dashboardAutoEmailInFlight = false;
  }
}

function startDashboardAutoEmailScheduler() {
  if (!dashboardSchedulerEnabled) {
    console.log('Dashboard scheduler is disabled via ENABLE_SCHEDULER.');
    return;
  }

  if (dashboardAutoEmailTimer) {
    return;
  }

  dashboardAutoEmailTimer = setInterval(() => {
    checkAndSendDashboardAutoEmail();
  }, dashboardAutoEmailCheckIntervalMs);

  checkAndSendDashboardAutoEmail();
}

function normalizeWhatsappNumber(number, defaultCountryCode) {
  const trimmed = String(number || '').trim().replace(/\s+/g, '');
  if (!trimmed) return '';

  // Preserve WhatsApp group IDs exactly (UltraMsg expects the @g.us suffix).
  const groupMatch = trimmed.match(/([0-9A-Za-z_-]+@g\.us)$/i);
  if (groupMatch) {
    return groupMatch[1].toLowerCase();
  }

  const countryDigits = String(defaultCountryCode || '27').replace(/\D/g, '');
  let digits = trimmed.replace(/\D/g, '');

  if (!digits) {
    return '';
  }

  if (digits.startsWith('0')) {
    digits = `${countryDigits}${digits.substring(1)}`;
  }

  return digits;
}

function isValidWhatsappTarget(value) {
  const target = String(value || '').trim();
  if (!target) {
    return false;
  }

  if (/@g\.us$/i.test(target)) {
    return true;
  }

  return /^\d{8,20}$/.test(target);
}

function parseUltraMsgResponse(body) {
  try {
    return JSON.parse(body || '{}');
  } catch (_error) {
    return null;
  }
}

function isUltraMsgSuccess(statusCode, parsedBody) {
  if (!(statusCode >= 200 && statusCode < 300)) {
    return false;
  }

  if (!parsedBody || typeof parsedBody !== 'object') {
    return true;
  }

  const sentValue = parsedBody.sent;
  if (typeof sentValue === 'boolean') {
    return sentValue;
  }

  if (typeof sentValue === 'string') {
    return sentValue.toLowerCase() === 'true' || sentValue === '1';
  }

  return true;
}

function buildDashboardWhatsappSvgMarkup(siteData, totals, reportDate, exportedAt) {
  const todayTotal = totals && totals.today != null ? totals.today : 0;
  const monthTotal = totals && totals.month != null ? totals.month : 0;
  const yearTotal = totals && totals.year != null ? totals.year : 0;
  const rowHeight = 34;
  const tableHeaderHeight = 38;
  const footerHeight = 40;
  const width = 1040;
  const tableX = 18;
  const tableY = 84;
  const tableWidth = width - (tableX * 2);
  const height = tableY + tableHeaderHeight + (siteData.length * rowHeight) + footerHeight + 10;

  const col1 = Math.round(tableWidth * 0.24);
  const col2 = Math.round(tableWidth * 0.18);
  const col3 = Math.round(tableWidth * 0.31);
  const col4 = tableWidth - col1 - col2 - col3;

  const xCol1 = tableX;
  const xCol2 = xCol1 + col1;
  const xCol3 = xCol2 + col2;
  const xCol4 = xCol3 + col3;

  const siteTextX = xCol1 + 10;
  const todayTextX = xCol2 + col2 - 10;
  const monthTextX = xCol3 + col3 - 10;
  const yearTextX = xCol4 + col4 - 10;

  const formatDashboardTonnage = (value) => `${formatTonnageForEmail(value)}t`;

  const rows = siteData.map((row, index) => {
    const rowTop = tableY + tableHeaderHeight + (index * rowHeight);
    const textY = rowTop + 23;
    const fill = index % 2 === 0 ? '#f4f4f6' : '#eef0f4';

    return `
      <rect x="${tableX}" y="${rowTop}" width="${tableWidth}" height="${rowHeight}" fill="${fill}" />
      <line x1="${tableX}" y1="${rowTop + rowHeight}" x2="${tableX + tableWidth}" y2="${rowTop + rowHeight}" stroke="#edf1f6" stroke-width="1" />
      <text x="${siteTextX}" y="${textY}" font-size="15" font-weight="700" fill="#29456f">${escapeHtml(row.site)}</text>
      <text x="${todayTextX}" y="${textY}" font-size="15" font-weight="700" fill="#29456f" text-anchor="end">${formatDashboardTonnage(row.todayTonnage)}</text>
      <text x="${monthTextX}" y="${textY}" font-size="15" font-weight="700" fill="#29456f" text-anchor="end">${formatDashboardTonnage(row.monthTonnage)}</text>
      <text x="${yearTextX}" y="${textY}" font-size="15" font-weight="700" fill="#29456f" text-anchor="end">${formatDashboardTonnage(row.yearTonnage)}</text>
    `;
  }).join('');

  const totalTop = tableY + tableHeaderHeight + (siteData.length * rowHeight);
  const totalTextY = totalTop + 27;

  return `
    <svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}" shape-rendering="geometricPrecision" text-rendering="geometricPrecision">
      <rect width="100%" height="100%" fill="#f3f4f7" />
      <text x="${width / 2}" y="38" font-size="44" font-weight="700" fill="#29456f" text-anchor="middle">Site Performance</text>
      <line x1="${tableX}" y1="56" x2="${tableX + tableWidth}" y2="56" stroke="#D2A24C" stroke-width="2" />

      <rect x="${tableX}" y="${tableY}" width="${tableWidth}" height="${tableHeaderHeight}" rx="10" fill="#e8ecf3" stroke="#d6dde7" stroke-width="1.4" />
      <rect x="${tableX}" y="${tableY}" width="${tableWidth}" height="${tableHeaderHeight}" fill="url(#tableHeader)" />
      <line x1="${tableX}" y1="${tableY + tableHeaderHeight}" x2="${tableX + tableWidth}" y2="${tableY + tableHeaderHeight}" stroke="#D2A24C" stroke-width="2" />

      <line x1="${xCol2}" y1="${tableY}" x2="${xCol2}" y2="${tableY + tableHeaderHeight}" stroke="#d6dde7" stroke-width="1.4" />
      <line x1="${xCol3}" y1="${tableY}" x2="${xCol3}" y2="${tableY + tableHeaderHeight}" stroke="#d6dde7" stroke-width="1.4" />
      <line x1="${xCol4}" y1="${tableY}" x2="${xCol4}" y2="${tableY + tableHeaderHeight}" stroke="#d6dde7" stroke-width="1.4" />

      <text x="${siteTextX}" y="${tableY + 22}" font-size="9" font-weight="700" fill="#29456f">Site Name</text>
      <text x="${xCol2 + 10}" y="${tableY + 22}" font-size="9" font-weight="700" fill="#29456f">Today (t)</text>
      <text x="${xCol3 + 10}" y="${tableY + 22}" font-size="9" font-weight="700" fill="#29456f">Month-to-Date (t)</text>
      <text x="${xCol4 + 10}" y="${tableY + 22}" font-size="9" font-weight="700" fill="#29456f">Year-to-Date (t)</text>

      ${rows}

      <rect x="${tableX}" y="${totalTop}" width="${tableWidth}" height="${footerHeight}" rx="0" fill="#eaedf3" />
      <line x1="${tableX}" y1="${totalTop}" x2="${tableX + tableWidth}" y2="${totalTop}" stroke="#D2A24C" stroke-width="2" />
      <line x1="${xCol2}" y1="${totalTop}" x2="${xCol2}" y2="${totalTop + footerHeight}" stroke="#d6dde7" stroke-width="1.4" />
      <line x1="${xCol3}" y1="${totalTop}" x2="${xCol3}" y2="${totalTop + footerHeight}" stroke="#d6dde7" stroke-width="1.4" />
      <line x1="${xCol4}" y1="${totalTop}" x2="${xCol4}" y2="${totalTop + footerHeight}" stroke="#d6dde7" stroke-width="1.4" />

      <text x="${siteTextX}" y="${totalTextY}" font-size="15" font-weight="700" fill="#29456f">TOTAL</text>
      <text x="${todayTextX}" y="${totalTextY}" font-size="15" font-weight="700" fill="#29456f" text-anchor="end">${formatDashboardTonnage(todayTotal)}</text>
      <text x="${monthTextX}" y="${totalTextY}" font-size="15" font-weight="700" fill="#29456f" text-anchor="end">${formatDashboardTonnage(monthTotal)}</text>
      <text x="${yearTextX}" y="${totalTextY}" font-size="15" font-weight="700" fill="#29456f" text-anchor="end">${formatDashboardTonnage(yearTotal)}</text>

      <rect x="${tableX}" y="${tableY}" width="${tableWidth}" height="${tableHeaderHeight + (siteData.length * rowHeight) + footerHeight}" rx="10" fill="none" stroke="#d6dde7" stroke-width="1.4" />

      <defs>
        <linearGradient id="tableHeader" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color="#f6f8fc" />
          <stop offset="100%" stop-color="#ecf0f6" />
        </linearGradient>
      </defs>
    </svg>
  `;
}

async function buildDashboardWhatsappImage(siteData, totals, reportDate, exportedAt) {
  const svgMarkup = buildDashboardWhatsappSvgMarkup(siteData, totals, reportDate, exportedAt);

  try {
    // UltraMsg image delivery is more reliable with PNG than SVG payloads.
    const sharp = require('sharp');
    const pngBuffer = await sharp(Buffer.from(svgMarkup), { density: 288 })
      .sharpen(0.7)
      .png({ compressionLevel: 9, adaptiveFiltering: false, palette: false })
      .toBuffer();
    return `data:image/png;base64,${pngBuffer.toString('base64')}`;
  } catch (error) {
    console.warn('Falling back to SVG WhatsApp image payload:', error.message || error);
    return `data:image/svg+xml;base64,${Buffer.from(svgMarkup).toString('base64')}`;
  }
}

async function sendDashboardSitePerformanceWhatsapp({ numbers, siteData, totals, reportImage }) {
  if (!Array.isArray(numbers) || numbers.length === 0) {
    const error = new Error('At least one WhatsApp number is required.');
    error.statusCode = 400;
    throw error;
  }

  if (!Array.isArray(siteData) || siteData.length === 0) {
    const error = new Error('No site data provided for WhatsApp report.');
    error.statusCode = 400;
    throw error;
  }

  const ultraBaseUrl = process.env.ULTRAMSG_BASE_URL || 'https://api.ultramsg.com';
  const ultraInstance = process.env.ULTRAMSG_INSTANCE;
  const ultraToken = process.env.ULTRAMSG_TOKEN;
  const defaultCountryCode = process.env.ULTRAMSG_DEFAULT_COUNTRY || '+27';

  if (!ultraInstance || !ultraToken) {
    const error = new Error('UltraMessage is not configured. Set ULTRAMSG_INSTANCE and ULTRAMSG_TOKEN on the server.');
    error.statusCode = 500;
    throw error;
  }

  const reportDate = new Date().toLocaleDateString();
  const endpoint = `${ultraBaseUrl.replace(/\/$/, '')}/${ultraInstance}/messages/image`;
  const messageBody = `Klerkscale - Quick-View Dashboard Site Performance - ${reportDate}`;
  const imageToSend = reportImage || await buildDashboardWhatsappImage(siteData, totals, reportDate, new Date().toLocaleString());
  const sendRunId = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;

  const results = [];
  const uniqueTargets = [];
  const seenTargets = new Set();

  for (const rawNumber of numbers) {
    const to = normalizeWhatsappNumber(rawNumber, defaultCountryCode);
    if (!to) {
      results.push({ number: rawNumber, success: false, error: 'Invalid number.' });
      continue;
    }

    if (!isValidWhatsappTarget(to)) {
      results.push({ number: rawNumber, success: false, error: 'Invalid WhatsApp target format.' });
      continue;
    }

    const targetKey = to.toLowerCase();
    if (seenTargets.has(targetKey)) {
      results.push({ number: to, success: true, skipped: true, message: 'Duplicate target skipped.' });
      continue;
    }

    seenTargets.add(targetKey);
    uniqueTargets.push(to);
  }

  if (whatsappSendDebugEnabled) {
    console.log(`[WA][${sendRunId}] pid=${process.pid} targets=${JSON.stringify(uniqueTargets)}`);
  }

  for (const to of uniqueTargets) {

      if (whatsappSendDebugEnabled) {
        console.log(`[WA][${sendRunId}] sending to=${to}`);
      }

    try {
      const response = await postFormUrlEncoded(endpoint, {
        token: ultraToken,
        to,
        caption: messageBody,
        image: imageToSend
      });

      const parsedBody = parseUltraMsgResponse(response.body);
      const success = isUltraMsgSuccess(response.statusCode, parsedBody);
      if (whatsappSendDebugEnabled) {
        const providerId = parsedBody && (parsedBody.id || parsedBody.message_id || parsedBody.msgId || null);
        console.log(`[WA][${sendRunId}] result to=${to} status=${response.statusCode} success=${success} providerId=${providerId || 'n/a'}`);
      }

      results.push({
        number: to,
        success,
        statusCode: response.statusCode,
        response: response.body,
        parsedResponse: parsedBody
      });
    } catch (err) {
      results.push({ number: to, success: false, error: err.message || 'Request failed' });
    }
  }

  const sent = results.filter((r) => r.success).length;
  const failed = results.length - sent;

  if (sent === 0) {
    const error = new Error('Failed to send WhatsApp report to all numbers.');
    error.statusCode = 500;
    error.details = { sent, failed, results };
    throw error;
  }

  return {
    message: failed > 0 ? `WhatsApp report sent to ${sent} number(s), ${failed} failed.` : `WhatsApp report sent to ${sent} number(s).`,
    sent,
    failed,
    results
  };
}

function postFormUrlEncoded(url, formData) {
  return new Promise((resolve, reject) => {
    const target = new URL(url);
    const postBody = new URLSearchParams(formData).toString();

    const req = https.request(
      {
        protocol: target.protocol,
        hostname: target.hostname,
        port: target.port || 443,
        path: `${target.pathname}${target.search}`,
        method: 'POST',
        headers: {
          'Content-Type': 'application/x-www-form-urlencoded',
          'Content-Length': Buffer.byteLength(postBody)
        }
      },
      (resp) => {
        let responseBody = '';
        resp.on('data', (chunk) => {
          responseBody += chunk;
        });
        resp.on('end', () => {
          resolve({ statusCode: resp.statusCode || 0, body: responseBody });
        });
      }
    );

    req.on('error', reject);
    req.write(postBody);
    req.end();
  });
}

apiRoutes.post('/dashboard/emailSitePerformance', async (req, res) => {
  try {
    const {
      to,
      subject,
      siteData,
      totals
    } = req.body || {};

    await sendDashboardSitePerformanceEmail({ to, subject, siteData, totals });

    res.json({ message: 'Dashboard email sent successfully.' });
  } catch (error) {
    console.error('Error sending dashboard email:', error);
    res.status(error.statusCode || 500).json({ error: error.message || 'Failed to send dashboard email.' });
  }
});

apiRoutes.get('/dashboard/emailSettings', async (req, res) => {
  try {
    const settings = await loadDashboardEmailSettings();
    res.json({
      enabled: settings.enabled,
      whatsappEnabled: settings.whatsappEnabled,
      time: settings.time,
      emails: settings.emails,
      whatsappNumbers: settings.whatsappNumbers
    });
  } catch (error) {
    console.error('Failed to load dashboard email settings:', error);
    res.status(500).json({ error: 'Failed to load dashboard email settings.' });
  }
});

apiRoutes.put('/dashboard/emailSettings', async (req, res) => {
  try {
    const enabled = req.body?.enabled === true || req.body?.enabled === 1 || req.body?.enabled === '1';
    const whatsappEnabled = req.body?.whatsappEnabled === true || req.body?.whatsappEnabled === 1 || req.body?.whatsappEnabled === '1';
    const time = String(req.body?.time || '').trim();
    const configuredWhatsappTime = time;
    const emails = normalizeEmailList(req.body?.emails);
    const whatsappNumbers = normalizeWhatsappList(req.body?.whatsappNumbers);
    const emailsJoined = emails.join(', ');
    const whatsappJoined = whatsappNumbers.join(', ');

    if (!/^([01]\d|2[0-3]):([0-5]\d)$/.test(time)) {
      return res.status(400).json({ error: 'Time must be in HH:mm format.' });
    }

    const invalidEmails = emails.filter((email) => !isValidEmail(email));
    if (invalidEmails.length > 0) {
      return res.status(400).json({ error: `Invalid email(s): ${invalidEmails.join(', ')}` });
    }

    if (enabled && emails.length === 0) {
      return res.status(400).json({ error: 'At least one email is required when auto-email is enabled.' });
    }

    if (whatsappEnabled && whatsappNumbers.length === 0) {
      return res.status(400).json({ error: 'At least one WhatsApp number is required when auto-WhatsApp is enabled.' });
    }

    await dbQuery(
      `
        INSERT INTO tblDashboardEmailSettings (
          singleton_id,
          auto_email_enabled,
          auto_whatsapp_enabled,
          auto_email_time,
          recipient_emails,
          recipient_whatsapp_numbers,
          last_sent_local_date,
          last_whatsapp_sent_local_date,
          last_whatsapp_schedule_time,
          updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, ?, NOW())
        ON DUPLICATE KEY UPDATE
          last_sent_local_date = CASE
            WHEN auto_email_enabled <> VALUES(auto_email_enabled)
              OR auto_email_time <> VALUES(auto_email_time)
              OR recipient_emails <> VALUES(recipient_emails)
            THEN NULL
            ELSE last_sent_local_date
          END,
          last_whatsapp_sent_local_date = CASE
            WHEN VALUES(auto_whatsapp_enabled) = 0
            THEN NULL
            WHEN auto_whatsapp_enabled <> VALUES(auto_whatsapp_enabled)
              OR auto_email_time <> VALUES(auto_email_time)
              OR recipient_whatsapp_numbers <> VALUES(recipient_whatsapp_numbers)
              OR IFNULL(LEFT(CAST(last_whatsapp_schedule_time AS CHAR), 5), '') <> LEFT(CAST(VALUES(last_whatsapp_schedule_time) AS CHAR), 5)
            THEN NULL
            ELSE last_whatsapp_sent_local_date
          END,
          last_whatsapp_send_attempt_time = CASE
            WHEN VALUES(auto_whatsapp_enabled) = 0
            THEN NULL
            WHEN auto_whatsapp_enabled <> VALUES(auto_whatsapp_enabled)
              OR auto_email_time <> VALUES(auto_email_time)
              OR recipient_whatsapp_numbers <> VALUES(recipient_whatsapp_numbers)
              OR IFNULL(LEFT(CAST(last_whatsapp_schedule_time AS CHAR), 5), '') <> LEFT(CAST(VALUES(last_whatsapp_schedule_time) AS CHAR), 5)
            THEN NULL
            ELSE last_whatsapp_send_attempt_time
          END,
          last_whatsapp_schedule_time = VALUES(last_whatsapp_schedule_time),
          auto_email_enabled = VALUES(auto_email_enabled),
          auto_whatsapp_enabled = VALUES(auto_whatsapp_enabled),
          auto_email_time = VALUES(auto_email_time),
          recipient_emails = VALUES(recipient_emails),
          recipient_whatsapp_numbers = VALUES(recipient_whatsapp_numbers),
          updated_at = NOW()
      `,
      [
        1,
        enabled ? 1 : 0,
        whatsappEnabled ? 1 : 0,
        time,
        emailsJoined,
        whatsappJoined,
        configuredWhatsappTime
      ]
    );

    res.json({
      message: 'Dashboard email settings saved successfully.',
      settings: {
        enabled,
        whatsappEnabled,
        time,
        emails,
        whatsappNumbers
      }
    });
  } catch (error) {
    console.error('Failed to save dashboard email settings:', error);
    res.status(500).json({ error: 'Failed to save dashboard email settings.' });
  }
});

apiRoutes.get('/dashboard/sitePerformanceSummary', async (req, res) => {
  try {
    const forceRefresh = String(req.query.forceRefresh || '').toLowerCase() === 'true';
    const reportData = await getCachedDashboardReportData(forceRefresh);
    res.setHeader('Cache-Control', 'no-store');
    return res.json(reportData);
  } catch (error) {
    console.error('Failed to load dashboard site performance summary:', error);
    return res.status(500).json({ error: 'Failed to load dashboard site performance summary.' });
  }
});

apiRoutes.get('/dashboard/ytdAdjustments', (req, res) => {
  const fyStartYear = Number(req.query.fyStartYear);

  if (!Number.isInteger(fyStartYear)) {
    return res.status(400).json({ error: 'Valid fyStartYear is required.' });
  }

  const query = `
    SELECT site_name, adjusted_ytd_tons, raw_ytd_at_adjustment
    FROM tblDashboardYtdAdjustments
    WHERE fy_start_year = ?
  `;

  db.query(query, [fyStartYear], (err, results) => {
    if (err) {
      console.error('Failed to load YTD adjustments:', err);
      return res.status(500).json({ error: 'Failed to load YTD adjustments.' });
    }

    const data = (results || []).map((row) => ({
      site: row.site_name,
      adjustedYtdTons: Number(row.adjusted_ytd_tons || 0),
      rawYtdAtAdjustment: row.raw_ytd_at_adjustment == null ? null : Number(row.raw_ytd_at_adjustment)
    }));

    res.json(data);
  });
});

apiRoutes.post('/dashboard/ytdAdjustments', (req, res) => {
  const fyStartYear = Number(req.body?.fyStartYear);
  const site = String(req.body?.site || '').trim();
  const adjustedYtdTons = req.body?.adjustedYtdTons;
  const rawYtdAtAdjustment = req.body?.rawYtdAtAdjustment;

  if (!Number.isInteger(fyStartYear)) {
    return res.status(400).json({ error: 'Valid fyStartYear is required.' });
  }

  if (!site) {
    return res.status(400).json({ error: 'Site is required.' });
  }

  if (adjustedYtdTons === null || adjustedYtdTons === undefined || adjustedYtdTons === '') {
    const deleteQuery = `
      DELETE FROM tblDashboardYtdAdjustments
      WHERE fy_start_year = ? AND site_name = ?
    `;

    return db.query(deleteQuery, [fyStartYear, site], (err) => {
      if (err) {
        console.error('Failed to clear YTD adjustment:', err);
        return res.status(500).json({ error: 'Failed to clear YTD adjustment.' });
      }

      invalidateDashboardSummaryCache();

      return res.json({ message: 'YTD adjustment cleared.' });
    });
  }

  const adjusted = Number(adjustedYtdTons);
  if (!Number.isFinite(adjusted) || adjusted < 0) {
    return res.status(400).json({ error: 'Adjusted YTD tons must be a valid non-negative number.' });
  }

  const rawAtAdjustment = Number(rawYtdAtAdjustment);
  if (!Number.isFinite(rawAtAdjustment) || rawAtAdjustment < 0) {
    return res.status(400).json({ error: 'Raw YTD at adjustment must be a valid non-negative number.' });
  }

  const upsertQuery = `
    INSERT INTO tblDashboardYtdAdjustments (fy_start_year, site_name, adjusted_ytd_tons, raw_ytd_at_adjustment)
    VALUES (?, ?, ?, ?)
    ON DUPLICATE KEY UPDATE
      adjusted_ytd_tons = VALUES(adjusted_ytd_tons),
      raw_ytd_at_adjustment = VALUES(raw_ytd_at_adjustment),
      updated_at = NOW()
  `;

  db.query(upsertQuery, [fyStartYear, site, adjusted, rawAtAdjustment], (err) => {
    if (err) {
      console.error('Failed to save YTD adjustment:', err);
      return res.status(500).json({ error: 'Failed to save YTD adjustment.' });
    }

    invalidateDashboardSummaryCache();

    return res.json({ message: 'YTD adjustment saved.' });
  });
});

apiRoutes.post('/dashboard/whatsappSitePerformance', async (req, res) => {
  try {
    const { numbers, siteData, totals, reportImage } = req.body || {};

    if (!reportImage || typeof reportImage !== 'string' || !reportImage.startsWith('data:image/')) {
      return res.status(400).json({ error: 'A valid report image is required.' });
    }

    const result = await sendDashboardSitePerformanceWhatsapp({ numbers, siteData, totals, reportImage });
    res.json(result);
  } catch (error) {
    console.error('Error sending WhatsApp dashboard report:', error);
    res.status(error.statusCode || 500).json({ error: error.message || 'Failed to send WhatsApp dashboard report.', ...(error.details || {}) });
  }
});

app.get('/', (req, res) => {
    res.setHeader('Content-Type', 'application/json');
    res.json({ message: 'Application is running successfully!' });
});



// Get all transactions
apiRoutes.get('/transactions', (req, res) => {
    const query = `
        SELECT t.* FROM tblTransaction t
        LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
        WHERE s.Site_Archived = 0 OR s.Site_Archived IS NULL
        ORDER BY t.tr_ID ASC
    `;
    db.query(query, (err, results) => {
        if (err) {
            console.error('Error retrieving transactions:', err);
            return res.status(500).send({ error: 'Failed to retrieve transactions' });
        }
        res.json(results);
    });
});

//get all for period
apiRoutes.get('/transactionsp', (req, res) => {
    const { startDate, endDate } = req.query;

    const query = `
        SELECT t.* FROM tblTransaction t
        LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
        WHERE t.tr_Sdate BETWEEN ? AND ?
        AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
        ORDER BY t.tr_ID ASC
    `;

    db.query(query, [startDate, endDate], (err, results) => {
        if (err) {
            console.error('Error retrieving transactions:', err);
            return res.status(500).send({ error: 'Failed to retrieve transactions' });
        }
        res.json(results);
    });
});

//get specific per site.
apiRoutes.get('/transactionspersite', (req, res) => {
    const { siteID } = req.query;

    const query = `
        SELECT t.* FROM tblTransaction t
        LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
        WHERE t.tr_SiteID = ?
        AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
        ORDER BY t.tr_ID ASC
    `;

    db.query(query, [siteID], (err, results) => {
        if (err) {
            console.error('Error retrieving transactions:', err);
            return res.status(500).send({ error: 'Failed to retrieve transactions' });
        }
        res.json(results);
    });
});

//get per site for period
apiRoutes.get('/transactionspersitedated', (req, res) => {
    const { startDate, endDate, siteID } = req.query;

    const query = `
        SELECT t.* FROM tblTransaction t
        LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
        WHERE t.tr_Sdate BETWEEN ? AND ? 
        AND t.tr_SiteID = ?
        AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
        ORDER BY t.tr_ID ASC`;

    db.query(query, [startDate, endDate, siteID], (err, results) => {
        if (err) {
            console.error('Error retrieving transactions:', err);
            return res.status(500).send({ error: 'Failed to retrieve transactions' });
        }
        res.json(results);
    });
});

// Add a transaction to db

// Simple in-memory rate limiter (per IP, 10 requests per minute)
const rateLimitMap = new Map();
const RATE_LIMIT = 10;
const RATE_LIMIT_WINDOW = 60 * 1000; // 1 minute

apiRoutes.post('/addTransaction', (req, res) => {
    const clientIp = req.headers['x-forwarded-for'] || req.connection.remoteAddress;
    const now = Date.now();
    if (!rateLimitMap.has(clientIp)) {
        rateLimitMap.set(clientIp, []);
    }
    const timestamps = rateLimitMap.get(clientIp).filter(ts => now - ts < RATE_LIMIT_WINDOW);
    if (timestamps.length >= RATE_LIMIT) {
        return res.status(429).json({ error: 'Too many requests. Please try again later.' });
    }
    timestamps.push(now);
    rateLimitMap.set(clientIp, timestamps);

    // Validate required fields
    const {
        tr_ID,
        tr_Fdate,
        tr_Sdate,
        tr_Reg,
        tr_Tare,
        tr_Gross,
        tr_Nett,
        tr_Treg,
        tr_Ttare,
        tr_Tgross,
        tr_Tnett,
        tr_T2reg,
        tr_T2tare,
        tr_T2gross,
        tr_T2nett,
        tr_Cust,
        tr_Haul,
        tr_Prod,
        tr_Order,
        tr_OrderOut,
        tr_Driver,
        tr_CustReff,
        tr_Comments,
        tr_Container,
        tr_ContainerTare,
        tr_I1,
        tr_I2,
        tr_I3,
        tr_I4,
        tr_O1,
        tr_O2,
        tr_O3,
        tr_O4,
        tr_Foperator,
        tr_Soperator,
        tr_Cname,
        tr_Ctel,
        tr_Caddress,
        tr_Cfax,
        tr_Movement,
        il_MultiCust1,
        il_MultiProd1,
        il_MultiNet1,
        il_MultiCust2,
        il_MultiProd2,
        il_MultiNet2,
        il_MultiCust3,
        il_MultiProd3,
        il_MultiNet3,
        il_MultiCust4,
        il_MultiProd4,
        il_MultiNet4,
        il_MultiCust5,
        il_MultiProd5,
        il_MultiNet5,
        il_MultiCust6,
        il_MultiProd6,
        il_MultiNet6,
        tr_tariff,
        tr_Total,
        tr_Waste,
        tr_Department,
        tr_IsCancel,
        tr_IsFree,
        tr_Mode,
        tr_VatAmount,
        tr_NettAmount,
        tr_StockPile,
        tr_Type,
        tr_Type2,
        tr_Temp,
        tr_Contract,
        tr_Initial,
        tr_Outstanding,
        tr_Distance,
        tr_Sample,
        tr_Supplier,
        tr_Barcode,
        tr_ID2,
        tr_DeliveryNote,
        tr_SupplierDeliveryNote,
        tr_Quantity,
        tr_LoadNr,
        tr_LoadTotal,
        tr_Litre,
        tr_TimeOffSite,
        tr_SampleNo,
        tr_recipe,
        tr_StockpileId,
        tr_SiteID,
        tr_CCell
    } = req.body;

    // Insert the new transaction
    const insertTransactionQuery = `
INSERT INTO tblTransaction (
    tr_ID, tr_Fdate, tr_Sdate, tr_Reg, tr_Tare, tr_Gross, tr_Nett, tr_Treg, tr_Ttare, tr_Tgross, tr_Tnett,
    tr_T2reg, tr_T2tare, tr_T2gross, tr_T2nett, tr_Cust, tr_Haul, tr_Prod, tr_Order, tr_OrderOut, tr_Driver,
    tr_CustReff, tr_Comments, tr_Container, tr_ContainerTare, tr_I1, tr_I2, tr_I3, tr_I4, tr_O1, tr_O2, tr_O3,
    tr_O4, tr_Foperator, tr_Soperator, tr_Cname, tr_Ctel, tr_Caddress, tr_Cfax, tr_Movement, il_MultiCust1,
    il_MultiProd1, il_MultiNet1, il_MultiCust2, il_MultiProd2, il_MultiNet2, il_MultiCust3, il_MultiProd3,
    il_MultiNet3, il_MultiCust4, il_MultiProd4, il_MultiNet4, il_MultiCust5, il_MultiProd5, il_MultiNet5,
    il_MultiCust6, il_MultiProd6, il_MultiNet6, tr_tariff, tr_Total, tr_Waste, tr_Department, tr_IsCancel,
    tr_IsFree, tr_Mode, tr_VatAmount, tr_NettAmount, tr_StockPile, tr_Type, tr_Type2, tr_Temp, tr_Contract,
    tr_Initial, tr_Outstanding, tr_Distance, tr_Sample, tr_Supplier, tr_Barcode, tr_ID2, tr_DeliveryNote,
    tr_SupplierDeliveryNote, tr_Quantity, tr_LoadNr, tr_LoadTotal, tr_Litre, tr_TimeOffSite, tr_SampleNo,
    tr_recipe, tr_StockpileId, tr_SiteID, tr_CCell
) VALUES (
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?, ?, ?,?,?,?,?,?,?,?,?,?,?,?,?
)`;

  const transactionValues = [
        tr_ID, tr_Fdate, tr_Sdate, tr_Reg, tr_Tare, tr_Gross, tr_Nett, tr_Treg, tr_Ttare, tr_Tgross, tr_Tnett,
        tr_T2reg, tr_T2tare, tr_T2gross, tr_T2nett, tr_Cust, tr_Haul, tr_Prod, tr_Order, tr_OrderOut, tr_Driver,
        tr_CustReff, tr_Comments, tr_Container, tr_ContainerTare, tr_I1, tr_I2, tr_I3, tr_I4, tr_O1, tr_O2, tr_O3,
        tr_O4, tr_Foperator, tr_Soperator, tr_Cname, tr_Ctel, tr_Caddress, tr_Cfax, tr_Movement, il_MultiCust1,
        il_MultiProd1, il_MultiNet1, il_MultiCust2, il_MultiProd2, il_MultiNet2, il_MultiCust3, il_MultiProd3,
        il_MultiNet3, il_MultiCust4, il_MultiProd4, il_MultiNet4, il_MultiCust5, il_MultiProd5, il_MultiNet5,
        il_MultiCust6, il_MultiProd6, il_MultiNet6, tr_tariff, tr_Total, tr_Waste, tr_Department, tr_IsCancel,
        tr_IsFree, tr_Mode, tr_VatAmount, tr_NettAmount, tr_StockPile, tr_Type, tr_Type2, tr_Temp, tr_Contract,
        tr_Initial, tr_Outstanding, tr_Distance, tr_Sample, tr_Supplier, tr_Barcode, tr_ID2, tr_DeliveryNote,
        tr_SupplierDeliveryNote, tr_Quantity, tr_LoadNr, tr_LoadTotal, tr_Litre, tr_TimeOffSite, tr_SampleNo,
        tr_recipe, tr_StockpileId, tr_SiteID, tr_CCell
  ];

  const checkTransactionQuery = 'SELECT tr_ID FROM tblTransaction WHERE tr_ID = ? LIMIT 1';
  db.query(checkTransactionQuery, [tr_ID], (checkErr, checkResults) => {
    if (checkErr) {
      console.error('Error checking transaction existence:', checkErr);
      return res.status(500).send({ error: 'Failed to check transaction' });
    }

    if (checkResults.length > 0) {
      console.log(`Transaction ${tr_ID} already exists. Skipping duplicate insert.`);
      return res.status(409).json({
        message: 'Transaction already exists.',
        duplicate: true,
        tr_ID
      });
    }

    db.query(insertTransactionQuery, transactionValues, (err) => {
      if (err) {
        console.error('Error inserting transaction:', err);
        return res.status(500).send({ error: 'Failed to insert transaction' });
      }

      return res.status(200).json({
        message: 'Transaction added successfully.',
        duplicate: false,
        tr_ID
      });
    });
  });
});


//get specific per site ID2
apiRoutes.get('/transactionspid', (req, res) => {
    const { siteID } = req.query;

    const query = `
        SELECT * FROM tblTransaction
        WHERE tr_ID2 = ?
        ORDER BY tr_ID2 ASC
    `;

    db.query(query, [siteID], (err, results) => {
        if (err) {
            console.error('Error retrieving transactions:', err);
            return res.status(500).send({ error: 'Failed to retrieve transactions' });
        }
        res.json(results);
    });
});

















//********************** */
//***CUSTOMER MANAGEMENT */ /******************************************************************* */
//********************** */


// Add a customer to the database
apiRoutes.post('/addCustomer', (req, res) => {
    const {
        cu_Code,
        cu_Name,
        cu_Details,
        cu_Date,
        cu_Type,
        cu_Tons,
        cu_TonsLeft, 
        cu_Site
    } = req.body;

    // Check if the customer code already exists
    const checkCustomerQuery = 'SELECT * FROM tblCustomer WHERE cu_Code = ?';
    db.query(checkCustomerQuery, [cu_Code], (err, results) => {
        if (err) {
            console.error('Error checking for existing cu_Code:', err);
            return res.status(500).send({ error: 'Failed to check for existing cu_Code' });
        }

        if (results.length > 0) {
            return res.status(400).json({ error: 'Customer code already exists!' });
        }

        // Insert the new customer
        const insertCustomerQuery = `
            INSERT INTO tblCustomer (
                cu_Code, cu_Name, cu_Details, cu_Date, cu_Type, cu_Tons, cu_TonsLeft, cu_Site, cu_IsDeleted, cu_LastModified
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, NOW())
        `;
        db.query(insertCustomerQuery, [
            cu_Code, cu_Name, cu_Details, cu_Date, cu_Type, cu_Tons, cu_TonsLeft, cu_Site
        ], (err) => {
            if (err) {
                console.error('Error inserting customer:', err);
                return res.status(500).send({ error: 'Failed to insert customer' });
            }

            res.json({ message: 'Customer added successfully.' });
        });
    });
});


//Get All Customers
apiRoutes.get('/customers', (req, res) => {
    const { site } = req.query;

    let query = `
        SELECT c.* FROM tblCustomer c
        LEFT JOIN tblSites s ON c.cu_Site = s.Site_Name
        WHERE (c.cu_IsDeleted = 0 OR c.cu_IsDeleted IS NULL)
        AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL OR c.cu_Site = 'All')`;
    let params = [];

    if (site) {
        query += ' AND c.cu_Site = ?';
        params.push(site);
    }

    query += ' ORDER BY c.cu_Name ASC';

    db.query(query, params, (err, results) => {
        if (err) {
            console.error('Error retrieving customers:', err);
            return res.status(500).send({ error: 'Failed to retrieve customers' });
        }
        res.json(results);
    });
});

// SYNC CUSTOMERS - Get customers modified after a specific timestamp (MUST be before /:name route)
apiRoutes.get('/customers/sync', (req, res) => {
  let { since, site } = req.query;

  if (!since) {
    return res.status(400).json({ error: 'since parameter is required (format: YYYY-MM-DD HH:MM:SS or YYYY-MM-DDTHH:MM:SS)' });
  }

  // Normalize the date format - replace T with space and handle URL encoding
  since = since.replace('T', ' ').replace(/\+/g, ' ').trim();

  // Validate date format
  const datePattern = /^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}:\d{2}$/;
  if (!datePattern.test(since)) {
    return res.status(400).json({ 
      error: 'Invalid date format. Expected: YYYY-MM-DD HH:MM:SS',
      received: since 
    });
  }

  // Handle both existing records (NULL cu_LastModified) and new records
  let query = `
    SELECT c.* FROM tblCustomer c
    LEFT JOIN tblSites s ON c.cu_Site = s.Site_Name
    WHERE (c.cu_LastModified > ? OR c.cu_LastModified IS NULL)
    AND (c.cu_IsDeleted = 0 OR c.cu_IsDeleted IS NULL)
    AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL OR c.cu_Site = "All")`;
  let params = [since];

  if (site) {
    query += ' AND (c.cu_Site = ? OR c.cu_Site = "All")';
    params.push(site);
  }

  query += ' ORDER BY cu_LastModified ASC';

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error syncing customers:', err);
      return res.status(500).send({ error: 'Failed to sync customers', details: err.message });
    }
    
    res.json({
      timestamp: new Date().toISOString().slice(0, 19).replace('T', ' '),
      count: results.length,
      customers: results
    });
  });
});

//Get Customer By Name
apiRoutes.get('/customers/:name', (req, res) => {
    const { name } = req.params;
    const query = 'SELECT * FROM tblCustomer WHERE cu_Name = ? ORDER BY cu_Name ASC';

    db.query(query, [name], (err, results) => {
        if (err) {
            console.error('Error retrieving customer:', err);
            return res.status(500).send({ error: 'Failed to retrieve customer' });
        }
        res.json(results);
    });
});

//update customer
apiRoutes.put('/updatecustomer', (req, res) => {
  const {
    cu_Code,
    cu_Name,
    cu_Details,
    cu_Date,
    cu_Type,
    cu_Tons,
    cu_TonsLeft,
    cu_Site,
    operator
  } = req.body;

  const updateQuery = `
    UPDATE tblCustomer SET
      cu_Name = ?, cu_Details = ?, cu_Date = ?, cu_Type = ?,
      cu_Tons = ?, cu_TonsLeft = ?, cu_Site = ?, cu_LastModified = NOW()
    WHERE cu_Code = ?
  `;

  db.query(updateQuery, [
    cu_Name, cu_Details, cu_Date, cu_Type,
    cu_Tons, cu_TonsLeft, cu_Site, cu_Code
  ], (err) => {
    if (err) {
      console.error('Error updating customer:', err);
      return res.status(500).json({ error: 'Failed to update customer' });
    }

    // Log the customer update with all details
    const operatorName = operator || 'Unknown';
    const action = `Updated customer: ${cu_Name} (Code: ${cu_Code}) - Details: ${cu_Details}, Type: ${cu_Type}, Tons: ${cu_Tons}, TonsLeft: ${cu_TonsLeft}, Site: ${cu_Site}, Date: ${cu_Date}`;
    
    writeLog(operatorName, action);

    res.json({ message: 'Customer updated successfully.' });
  });
});


// DELETE CUSTOMER (Soft Delete)
apiRoutes.post('/deleteCustomer', (req, res) => {
  const { cu_Code, cu_Name } = req.body;

  if (!cu_Code || !cu_Name) {
    return res.status(400).json({ error: 'cu_Code and cu_Name are required' });
  }

  const sql = `UPDATE tblCustomer SET cu_IsDeleted = 1, cu_LastModified = NOW() WHERE cu_Code = ? AND cu_Name = ? LIMIT 1`;
  db.query(sql, [cu_Code, cu_Name], (err, result) => {
    if (err) {
      console.error('Error deleting customer:', err);
      return res.status(500).json({ error: 'Failed to delete customer' });
    }
    if (result.affectedRows === 0) {
      return res.status(404).json({ error: 'Customer not found' });
    }

    res.json({ message: 'Customer deleted successfully.' });
  });
});



//********************** */
//***SUPPLIER MANAGEMENT */ /******************************************************************* */
//********************** */
apiRoutes.post('/addSupplier', (req, res) => {
    const { su_Code, su_Name, su_Details, su_Date } = req.body;

    const checkSupplierQuery = 'SELECT * FROM tblSupplier WHERE su_Code = ?';
    db.query(checkSupplierQuery, [su_Code], (err, results) => {
        if (err) {
            console.error('Error checking for existing su_Code:', err);
            return res.status(500).send({ error: 'Failed to check for existing su_Code' });
        }

        if (results.length > 0) {
            return res.status(400).json({ error: 'Supplier code already exists!' });
        }

        const insertSupplierQuery = `
            INSERT INTO tblSupplier (
                su_Code, su_Name, su_Details, su_Date, su_IsDeleted, su_LastModified
            ) VALUES (?, ?, ?, ?, 0, NOW())
        `;
        db.query(insertSupplierQuery, [
            su_Code, su_Name, su_Details, su_Date
        ], (err) => {
            if (err) {
                console.error('Error inserting supplier:', err);
                return res.status(500).send({ error: 'Failed to insert supplier' });
            }

            res.json({ message: 'Supplier added successfully.' });
        });
    });
});



//Get all suppliers
apiRoutes.get('/suppliers', (req, res) => {
    const query = 'SELECT * FROM tblSupplier WHERE (su_IsDeleted = 0 OR su_IsDeleted IS NULL) ORDER BY su_Name ASC';
    db.query(query, (err, results) => {
        if (err) {
            console.error('Error retrieving suppliers:', err);
            return res.status(500).send({ error: 'Failed to retrieve suppliers' });
        }
        res.json(results);
    });
});

// SYNC SUPPLIERS - Get suppliers modified after a specific timestamp (MUST be before /:name route)
apiRoutes.get('/suppliers/sync', (req, res) => {
  let { since } = req.query;

  if (!since) {
    return res.status(400).json({ error: 'since parameter is required (format: YYYY-MM-DD HH:MM:SS or YYYY-MM-DDTHH:MM:SS)' });
  }

  // Normalize the date format - replace T with space and handle URL encoding
  since = since.replace('T', ' ').replace(/\+/g, ' ').trim();

  // Validate date format
  const datePattern = /^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}:\d{2}$/;
  if (!datePattern.test(since)) {
    return res.status(400).json({ 
      error: 'Invalid date format. Expected: YYYY-MM-DD HH:MM:SS',
      received: since 
    });
  }

  // Handle both existing records (NULL su_LastModified) and new records
  let query = 'SELECT * FROM tblSupplier WHERE (su_LastModified > ? OR su_LastModified IS NULL) ORDER BY su_LastModified ASC';
  let params = [since];

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error syncing suppliers:', err);
      return res.status(500).send({ error: 'Failed to sync suppliers', details: err.message });
    }
    
    res.json({
      timestamp: new Date().toISOString().slice(0, 19).replace('T', ' '),
      count: results.length,
      suppliers: results
    });
  });
});



//get supplier by name
apiRoutes.get('/suppliers/:name', (req, res) => {
    const { name } = req.params;
    const query = 'SELECT * FROM tblSupplier WHERE su_Name = ? ORDER BY su_Name ASC';

    db.query(query, [name], (err, results) => {
        if (err) {
            console.error('Error retrieving supplier:', err);
            return res.status(500).send({ error: 'Failed to retrieve supplier' });
        }
        res.json(results);
    });
});

// DELETE supplier by code (Soft Delete)
apiRoutes.post('/deleteSupplier', (req, res) => {
  const { su_Code, su_Name } = req.body;

  if (!su_Code || !su_Name) {
    return res.status(400).json({ error: 'su_Code and su_Name are required' });
  }

  const sql = `UPDATE tblSupplier SET su_IsDeleted = 1, su_LastModified = NOW() WHERE su_Code = ? AND su_Name = ? LIMIT 1`;
  db.query(sql, [su_Code, su_Name], (err, result) => {
    if (err) {
      console.error('Error deleting supplier:', err);
      return res.status(500).json({ error: 'Failed to delete supplier' });
    }
    if (result.affectedRows === 0) {
      return res.status(404).json({ error: 'Supplier not found' });
    }

    res.json({ message: 'Supplier deleted successfully.' });
  });
});


//EDIT Supplier.





//********************** */
//***RECIPE MANAGEMENT */ /******************************************************************* */
//********************** */
apiRoutes.post('/addRecipe', (req, res) => {
    const {
        re_code, re_name,
        re_item1, re_qty1, re_unit1,
        re_item2, re_qty2, re_unit2,
        re_item3, re_qty3, re_unit3,
        re_item4, re_qty4, re_unit4,
        re_item5, re_qty5, re_unit5,
        re_item6, re_qty6, re_unit6,
        re_item7, re_qty7, re_unit7,
        re_item8, re_qty8, re_unit8,
        re_item9, re_qty9, re_unit9,
        re_item10, re_qty10, re_unit10,
        re_Site
    } = req.body;

    const checkRecipeQuery = `
        SELECT * FROM tblRecipe 
        WHERE re_code = ? AND re_Site = ? AND re_name = ?
    `;

    db.query(checkRecipeQuery, [re_code, re_Site, re_name], (err, results) => {
        if (err) {
            console.error('Error checking for existing recipe:', err);
            return res.status(500).send({ error: 'Failed to check for existing recipe' });
        }

        // ✅ If recipe exists, skip insert & return success silently
        if (results.length > 0) {
            return res.status(200).json({ message: 'Recipe already exists, skipping.' });
        }

        const insertRecipeQuery = `
            INSERT INTO tblRecipe (
                re_code, re_name,
                re_item1, re_qty1, re_unit1,
                re_item2, re_qty2, re_unit2,
                re_item3, re_qty3, re_unit3,
                re_item4, re_qty4, re_unit4,
                re_item5, re_qty5, re_unit5,
                re_item6, re_qty6, re_unit6,
                re_item7, re_qty7, re_unit7,
                re_item8, re_qty8, re_unit8,
                re_item9, re_qty9, re_unit9,
                re_item10, re_qty10, re_unit10,
                re_Site, re_IsDeleted, re_LastModified
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NOW())
        `;

        db.query(insertRecipeQuery, [
            re_code, re_name,
            re_item1, re_qty1, re_unit1,
            re_item2, re_qty2, re_unit2,
            re_item3, re_qty3, re_unit3,
            re_item4, re_qty4, re_unit4,
            re_item5, re_qty5, re_unit5,
            re_item6, re_qty6, re_unit6,
            re_item7, re_qty7, re_unit7,
            re_item8, re_qty8, re_unit8,
            re_item9, re_qty9, re_unit9,
            re_item10, re_qty10, re_unit10,
            re_Site
        ], (err) => {
            if (err) {
                console.error('Error inserting recipe:', err);
                return res.status(500).send({ error: 'Failed to insert recipe' });
            }

            res.json({ message: 'Recipe added successfully.' });
        });
    });
});
//

//Get All Recipes
apiRoutes.get('/recipes', (req, res) => {
    const query = `
        SELECT r.* FROM tblRecipe r
        LEFT JOIN tblSites s ON r.re_Site = s.Site_Name
        WHERE (r.re_IsDeleted = 0 OR r.re_IsDeleted IS NULL)
        AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL OR r.re_Site = 'All' OR r.re_Site = 'Disabled')
        ORDER BY r.re_name ASC`;
    db.query(query, (err, results) => {
        if (err) {
            console.error('Error retrieving recipes:', err);
            return res.status(500).send({ error: 'Failed to retrieve recipes' });
        }
        res.json(results);
    });
});

// SYNC RECIPES - Get recipes modified after a specific timestamp
apiRoutes.get('/recipes/sync', (req, res) => {
  let { since, site } = req.query;

  if (!since) {
    return res.status(400).json({ error: 'since parameter is required (format: YYYY-MM-DD HH:MM:SS or YYYY-MM-DDTHH:MM:SS)' });
  }

  // Normalize the date format - replace T with space and handle URL encoding
  since = since.replace('T', ' ').replace(/\+/g, ' ').trim();

  // Validate date format
  const datePattern = /^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}:\d{2}$/;
  if (!datePattern.test(since)) {
    return res.status(400).json({ 
      error: 'Invalid date format. Expected: YYYY-MM-DD HH:MM:SS',
      received: since 
    });
  }

  // Handle both existing records (NULL re_LastModified) and new records
  let query = `
    SELECT r.* FROM tblRecipe r
    LEFT JOIN tblSites s ON r.re_Site = s.Site_Name
    WHERE (r.re_LastModified > ? OR r.re_LastModified IS NULL)
    AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL OR r.re_Site = 'All' OR r.re_Site = 'Disabled')`;
  let params = [since];

  // Filter by site if provided (recipes are site-specific)
  if (site) {
    query += ' AND r.re_Site = ?';
    params.push(site);
  }

  query += ' ORDER BY r.re_LastModified ASC';

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error syncing recipes:', err);
      return res.status(500).send({ error: 'Failed to sync recipes', details: err.message });
    }
    
    res.json({
      timestamp: new Date().toISOString().slice(0, 19).replace('T', ' '),
      count: results.length,
      recipes: results
    });
  });
});

//Get All Recipes For SPECIFIC site
apiRoutes.get('/recipes/:site', (req, res) => {
    const { site } = req.params;
    const query = 'SELECT * FROM tblRecipe WHERE re_Site = ? ORDER BY re_Name ASC';

    db.query(query, [site], (err, results) => {
        if (err) {
            console.error('Error retrieving recipe:', err);
            return res.status(500).send({ error: 'Failed to retrieve recipe' });
        }
        res.json(results);
    });
});


//POST request to edit recipes.
apiRoutes.post('/updateRecipe', (req, res) => {
    const {
        re_code, re_name,
        re_item1, re_qty1, re_unit1,
        re_item2, re_qty2, re_unit2,
        re_item3, re_qty3, re_unit3,
        re_item4, re_qty4, re_unit4,
        re_item5, re_qty5, re_unit5,
        re_item6, re_qty6, re_unit6,
        re_item7, re_qty7, re_unit7,
        re_item8, re_qty8, re_unit8,
        re_item9, re_qty9, re_unit9,
        re_item10, re_qty10, re_unit10,
        re_Site
    } = req.body;

    const updateQuery = `
        UPDATE tblRecipe SET
            re_name = ?,
            re_item1 = ?, re_qty1 = ?, re_unit1 = ?,
            re_item2 = ?, re_qty2 = ?, re_unit2 = ?,
            re_item3 = ?, re_qty3 = ?, re_unit3 = ?,
            re_item4 = ?, re_qty4 = ?, re_unit4 = ?,
            re_item5 = ?, re_qty5 = ?, re_unit5 = ?,
            re_item6 = ?, re_qty6 = ?, re_unit6 = ?,
            re_item7 = ?, re_qty7 = ?, re_unit7 = ?,
            re_item8 = ?, re_qty8 = ?, re_unit8 = ?,
            re_item9 = ?, re_qty9 = ?, re_unit9 = ?,
            re_item10 = ?, re_qty10 = ?, re_unit10 = ?,
            re_Site = ?, re_LastModified = NOW()
        WHERE re_code = ?
    `;

    db.query(updateQuery, [
        re_name,
        re_item1, re_qty1, re_unit1,
        re_item2, re_qty2, re_unit2,
        re_item3, re_qty3, re_unit3,
        re_item4, re_qty4, re_unit4,
        re_item5, re_qty5, re_unit5,
        re_item6, re_qty6, re_unit6,
        re_item7, re_qty7, re_unit7,
        re_item8, re_qty8, re_unit8,
        re_item9, re_qty9, re_unit9,
        re_item10, re_qty10, re_unit10,
        re_Site,
        re_code
    ], (err, result) => {
        if (err) {
            console.error('Error updating recipe:', err);
            return res.status(500).send({ error: 'Failed to update recipe' });
        }

        if (result.affectedRows === 0) {
            return res.status(404).json({ error: 'Recipe not found' });
        }

        res.json({ message: 'Recipe updated successfully.' });
    });
});



//DELETE EP (Soft Delete)
apiRoutes.post('/deleteRecipe', (req, res) => {
  const { re_code, re_Site } = req.body;
  if (!re_code || !re_Site) {
    return res.status(400).json({ error: 're_code and re_Site are required' });
  }

  const sql = `UPDATE tblRecipe SET re_IsDeleted = 1, re_LastModified = NOW() WHERE re_code = ? AND re_Site = ? LIMIT 1`;
  db.query(sql, [re_code, re_Site], (err, result) => {
    if (err) return res.status(500).json({ error: 'Failed to delete recipe' });
    if (result.affectedRows === 0) return res.status(404).json({ error: 'Recipe not found' });
    res.json({ message: 'Recipe deleted successfully.' });
  });
});




//********************************************************************************* MANAGE SITES *********************************************************/ 
// Add new site
apiRoutes.post('/addSite', (req, res) => {
    const { Site_ID, Site_Name } = req.body;

    const checkSiteQuery = 'SELECT * FROM tblSites WHERE Site_ID = ?';
    db.query(checkSiteQuery, [Site_ID], (err, results) => {
        if (err) {
            console.error('Error checking for existing Site_ID:', err);
            return res.status(500).send({ error: 'Failed to check for existing Site_ID' });
        }

        if (results.length > 0) {
            return res.status(400).json({ error: 'Site code already exists!' });
        }

        const insertSiteQuery = `
            INSERT INTO tblSites (
                Site_ID, Site_Name
            ) VALUES (?, ?)
        `;
        db.query(insertSiteQuery, [Site_ID, Site_Name], (err) => {
            if (err) {
                console.error('Error inserting site:', err);
                return res.status(500).send({ error: 'Failed to insert site' });
            }

            res.json({ message: 'Site added successfully.' });
        });
    });
});

// Archive site by name
apiRoutes.put('/archivesite/:name', (req, res) => {
  const siteName = req.params.name;

  const archiveQuery = 'UPDATE tblSites SET Site_Archived = 1 WHERE Site_Name = ?';
  db.query(archiveQuery, [siteName], (err, result) => {
    if (err) {
      console.error('❌ Error archiving site:', err);
      return res.status(500).json({ error: 'Failed to archive site' });
    }

    if (result.affectedRows === 0) {
      return res.status(404).json({ error: 'Site not found' });
    }

    const operator = req.body.operator || 'System';
    const action = `Archived site: ${siteName}`;
    writeLog(operator, action);

    res.json({ message: '✅ Site archived successfully' });
  });
});

// Unarchive site by name
apiRoutes.put('/unarchivesite/:name', (req, res) => {
  const siteName = req.params.name;

  const unarchiveQuery = 'UPDATE tblSites SET Site_Archived = 0 WHERE Site_Name = ?';
  db.query(unarchiveQuery, [siteName], (err, result) => {
    if (err) {
      console.error('❌ Error unarchiving site:', err);
      return res.status(500).json({ error: 'Failed to unarchive site' });
    }

    if (result.affectedRows === 0) {
      return res.status(404).json({ error: 'Site not found' });
    }

    const operator = req.body.operator || 'System';
    const action = `Unarchived site: ${siteName}`;
    writeLog(operator, action);

    res.json({ message: '✅ Site unarchived successfully' });
  });
});



// Get all sites (excludes archived by default unless includeArchived=true)
apiRoutes.get('/getsites', (req, res) => {
    const includeArchived = req.query.includeArchived === 'true';
    let query = 'SELECT * FROM tblSites';
    
    if (!includeArchived) {
        query += ' WHERE Site_Archived = 0';
    }
    
    query += ' ORDER BY Site_Name ASC';
    
    db.query(query, (err, results) => {
        if (err) {
            console.error('Error retrieving sites:', err);
            return res.status(500).send({ error: 'Failed to retrieve sites' });
        }
        res.json(results);
    });
});







//********************** */
//***USER MANAGEMENT */ /******************************************************************* */
//********************** */
/*
apiRoutes.post('/addUser', (req, res) => {
    const { us_Name, us_Pass } = req.body;

    const checkUserQuery = 'SELECT * FROM tblUsers WHERE us_Name = ?';
    db.query(checkUserQuery, [us_Name], (err, results) => {
        if (err) {
            console.error('Error checking for existing us_Name:', err);
            return res.status(500).send({ error: 'Failed to check for existing us_Name' });
        }

        if (results.length > 0) {
            return res.status(400).json({ error: 'User already exists!' });
        }

        const insertSupplierQuery = `
            INSERT INTO tblUsers (
                us_Name, us_Pass
            ) VALUES (?, ?)
        `;
        db.query(insertSupplierQuery, [
            us_Name, us_Pass
        ], (err) => {
            if (err) {
                console.error('Error inserting user:', err);
                return res.status(500).send({ error: 'Failed to insert user' });
            }

            res.json({ message: 'User added successfully.' });
        });
    });
});*/

apiRoutes.post('/addUser', (req, res) => {
    const { us_Name, us_Pass, us_Role, us_Site, us_Application } = req.body;

    const checkUserQuery = 'SELECT * FROM tblUsers WHERE us_Name = ?';
    db.query(checkUserQuery, [us_Name], (err, results) => {
        if (err) {
            console.error('Error checking for existing us_Name:', err);
            return res.status(500).send({ error: 'Failed to check for existing us_Name' });
        }

        if (results.length > 0) {
            return res.status(400).json({ error: 'User already exists!' });
        }

        const insertUserQuery = `
            INSERT INTO tblUsers (
                us_Name, us_Pass, us_Role, us_Site, us_Application, us_IsDeleted, us_LastModified
            ) VALUES (?, ?, ?, ?, ?, 0, NOW())
        `;
        db.query(insertUserQuery, [
            us_Name, us_Pass, us_Role, us_Site, us_Application
        ], (err) => {
            if (err) {
                console.error('Error inserting user:', err);
                return res.status(500).send({ error: 'Failed to insert user' });
            }

            res.json({ message: 'User added successfully.' });
        });
    });
});

// Sync users - Get users modified since a timestamp for a specific site
apiRoutes.get('/users/sync', (req, res) => {
    const { since, site } = req.query;

    if (!since) {
        return res.status(400).json({ error: 'Missing required parameter: since' });
    }

    // Normalize timestamp (handle both URL encoded and 'T' separator)
    const normalizedSince = since.replace(/T|\+/g, ' ');

    // Build query based on site parameter
    let query;
    let params = [normalizedSince];

    if (site && site.toLowerCase() !== 'all') {
        query = `
            SELECT * FROM tblUsers 
            WHERE us_LastModified > ? 
            AND (us_Site = ? OR us_Site = 'All')
            ORDER BY us_LastModified ASC
        `;
        params.push(site);
    } else {
        query = `
            SELECT * FROM tblUsers 
            WHERE us_LastModified > ?
            ORDER BY us_LastModified ASC
        `;
    }

    db.query(query, params, (err, results) => {
        if (err) {
            console.error('Error retrieving users sync:', err);
            return res.status(500).json({ error: 'Failed to retrieve users sync', details: err.message });
        }

        const response = {
            lastSync: new Date().toISOString().slice(0, 19).replace('T', ' '),
            count: results.length,
            users: results
        };

        res.json(response);
    });
});

// Get all sites
apiRoutes.get('/getUsers', (req, res) => {
    const query = 'SELECT * FROM tblUsers WHERE us_IsDeleted = 0 OR us_IsDeleted IS NULL ORDER BY us_Name ASC';
    db.query(query, (err, results) => {
        if (err) {
            console.error('Error retrieving users:', err);
            return res.status(500).send({ error: 'Failed to retrieve users' });
        }
        res.json(results);
    });
});

apiRoutes.get('/getUsersWB', (req, res) => {
    const application = req.query.application || 'all';
    const site = req.query.site || 'all';

    // Start with base query
    let query = 'SELECT * FROM tblUsers';
    const params = [];

    // Dynamically add WHERE conditions only if needed
    const conditions = ['(us_IsDeleted = 0 OR us_IsDeleted IS NULL)'];
    if (application.toLowerCase() !== 'all') {
        conditions.push('us_Application = ?');
        params.push(application);
    }
    if (site.toLowerCase() !== 'all') {
        conditions.push('us_Site = ?');
        params.push(site);
    }

    // Add WHERE clause if we have filters
    if (conditions.length > 0) {
        query += ' WHERE ' + conditions.join(' AND ');
    }

    query += ' ORDER BY us_Name ASC';

    db.query(query, params, (err, results) => {
        if (err) {
            console.error('Error retrieving users:', err);
            return res.status(500).send({ error: 'Failed to retrieve users' });
        }
        res.json(results);
    });
});


// DELETE user by name
apiRoutes.delete('/deleteuser/:name', (req, res) => {
  const siteName = req.params.name;

  const deleteQuery = 'UPDATE tblUsers SET us_IsDeleted = 1, us_LastModified = NOW() WHERE us_Name = ?';
  db.query(deleteQuery, [siteName], (err, result) => {
    if (err) {
      console.error('❌ Error deleting user:', err);
      return res.status(500).json({ error: 'Failed to delete user' });
    }

    if (result.affectedRows === 0) {
      return res.status(404).json({ error: 'User not found' });
    }

    res.json({ message: '✅ User deleted successfully' });
  });
});






//******************************STOCK TRANSACTION SYNC */
apiRoutes.post('/addStock', (req, res) => {
    console.log('Body received:', req.body);

    const { pr_Code, sp_Id, st_Type, st_Quantity, st_Weight, st_Date, st_Site } = req.body;

    if (!pr_Code || !sp_Id) {
        return res.status(400).json({ error: 'Missing required fields: pr_Code or sp_Id' });
    }

    const insertQuery = `
        INSERT INTO tblStock (
            pr_Code, sp_Id, st_Type, st_Quantity, st_Weight, st_Date, st_Site
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
    `;

    db.query(insertQuery, [pr_Code, sp_Id, st_Type, st_Quantity, st_Weight, st_Date, st_Site], (err) => {
        if (err) {
            console.error('Insert failed:', err);
            return res.status(500).json({ error: 'Insert failed', details: err });
        }

        res.json({ message: 'Stock inserted successfully' });
    });
});

// Get all sites
apiRoutes.get('/getStock', (req, res) => {
    const query = 'SELECT * FROM tblStock';
    db.query(query, (err, results) => {
        if (err) {
            console.error('Error retrieving users:', err);
            return res.status(500).send({ error: 'Failed to retrieve users' });
        }
        res.json(results);
    });
});


//Get per type
// Get all stock by date and type
/*
apiRoutes.get('/stocks', (req, res) => {
    
    const { startDate, endDate, type } = req.query;
console.log('Hit Stocks - ', type);
    if (!startDate || !endDate) {
        return res.status(400).json({ error: 'Missing required parameters: startDate or endDate' });
    }

    let query = `
        SELECT s.* 
        FROM tblStock s
        LEFT JOIN tblProduct p ON s.pr_Code = p.pr_Code
        LEFT JOIN tblRecipe r ON p.pr_Name = r.re_code
        WHERE r.re_code IS NULL
        AND s.st_Date BETWEEN ? AND ?
    `;

    const params = [startDate, endDate];

    if (type === 'In') {
        query += " AND s.st_Type = 'Inwards'";
    } else if (type === 'Out') {
        query += " AND s.st_Type != 'Inwards'";
    } else if (type === 'Transfer') {
        query += " AND s.st_Type = 'Transfer'";
    }

    db.query(query, params, (err, results) => {
        if (err) {
            console.error('Error retrieving stock:', err);
            return res.status(500).send({ error: 'Failed to retrieve stock' });
        }

        // Optional: convert to match C# logic for Despatch making weight/quantity negative if needed

        res.json(results);
    });
});
*/
apiRoutes.get('/stocks', (req, res) => {
    const { startDate, endDate, type, site } = req.query;
    console.log('Hit Stocks - ', type, 'Site:', site);
  const normalizedSite = typeof site === 'string' ? site.trim() : '';
  const siteTokens = [];

  if (normalizedSite) {
    const tokens = new Set();
    const words = normalizedSite.split(/\s+/).filter(Boolean);
    const compact = words.join('');

    tokens.add(normalizedSite.toUpperCase());
    if (compact) {
      tokens.add(compact.toUpperCase());
    }

    if (words.length > 1) {
      tokens.add(words.map((word) => word.charAt(0)).join('').toUpperCase());
    } else if (words.length === 1) {
      tokens.add(words[0].charAt(0).toUpperCase());
    }

    siteTokens.push(...Array.from(tokens));
  }

    if (!startDate || !endDate) {
        return res.status(400).json({ error: 'Missing required parameters: startDate or endDate' });
    }

    let query = `
        SELECT s.* 
        FROM tblStock s
        LEFT JOIN tblProduct p ON s.pr_Code = p.pr_Code
        LEFT JOIN tblRecipe r ON p.pr_Name = r.re_code
        LEFT JOIN tblSites ts ON TRIM(s.st_Site) = TRIM(ts.Site_Name) OR TRIM(s.st_Site) = CAST(ts.Site_ID AS CHAR)
        WHERE r.re_code IS NULL
        AND s.st_Date BETWEEN ? AND ?
    `;

    const params = [startDate, endDate];

    if (type === 'In') {
        query += " AND s.st_Type = 'Inwards'";
    } else if (type === 'Out') {
        query += " AND s.st_Type = 'Despatch'";
    } else if (type === 'Transfer') {
        query += " AND s.st_Type = 'Transfer'";
    }

    if (normalizedSite && normalizedSite.toLowerCase() !== 'all') {
      const tokenPlaceholders = siteTokens.map(() => '?').join(', ');
        query += `
            AND (
                TRIM(s.st_Site) = TRIM(?)
                OR TRIM(COALESCE(ts.Site_Name, '')) = TRIM(?)
                OR CAST(ts.Site_ID AS CHAR) = TRIM(?)
          OR UPPER(TRIM(s.st_Site)) IN (${tokenPlaceholders})
            )
        `;
      params.push(normalizedSite, normalizedSite, normalizedSite, ...siteTokens);
    }

    db.query(query, params, (err, results) => {
        if (err) {
            console.error('Error retrieving stock:', err);
            return res.status(500).send({ error: 'Failed to retrieve stock' });
        }

        res.json(results);
    });
});

// Stock Comparison Report - Get product totals with recipe breakdown
// Handles transactions by checking if tr_Prod is a recipe or product
// For recipes, breaks down to ingredient products using tblRecipeHistory
// Handles transactions by checking if tr_Prod is a recipe or product
// For recipes, breaks down to ingredient products using tblRecipeHistory
// Diagnostic endpoint to check transactions
apiRoutes.get('/stockComparisonDiag', (req, res) => {
    const query = `
        SELECT COUNT(*) as total_transactions, 
               MIN(tr_Sdate) as oldest_date,
               MAX(tr_Sdate) as newest_date
        FROM tblTransaction
    `;
    
    db.query(query, (err, results) => {
        if (err) {
            return res.status(500).json({ error: err.message });
        }
        
        const diagQuery = `
            SELECT tr_Prod, tr_Type, tr_Sdate, tr_Nett, tr_SiteID
            FROM tblTransaction
            ORDER BY tr_Sdate DESC
            LIMIT 5
        `;
        
        db.query(diagQuery, (err, samples) => {
            if (err) {
                return res.status(500).json({ error: err.message });
            }
            
            res.json({
                summary: results[0],
                samples: samples
            });
        });
    });
});

apiRoutes.get('/stockComparisonReport', (req, res) => {
    const { startDate, endDate, type, site } = req.query;
    
    console.log('Stock Comparison Report - Params:', { startDate, endDate, type, site });

    if (!startDate || !endDate) {
        return res.status(400).json({ error: 'Missing required parameters: startDate or endDate' });
    }

    // Parse dates - convert to MySQL DATE format for reliable comparison
    let startDateOnly = startDate;
    let endDateOnly = endDate;
    
    // Extract just the date part if time is included
    if (startDate.includes('T')) {
        startDateOnly = startDate.split('T')[0];
    }
    if (endDate.includes('T')) {
        endDateOnly = endDate.split('T')[0];
    }

    console.log('Date range:', { startDateOnly, endDateOnly });

    // Step 1: Get all transactions for the date range
    let transactionQuery = `
        SELECT t.* 
        FROM tblTransaction t
        WHERE DATE(t.tr_Sdate) BETWEEN ? AND ?
    `;

    const params = [startDateOnly, endDateOnly];

    // Filter by transaction type (In = Inwards, Out = Despatch + Transfer)
    if (type === 'In') {
        transactionQuery += " AND t.tr_Type2 = 'Inwards'";
    } else if (type === 'Out') {
        transactionQuery += " AND t.tr_Type2 IN ('Despatch', 'Transfer')";
    }

    if (site && site !== 'All' && site !== '') {
        console.log('Filtering by site:', site);
        transactionQuery += " AND t.tr_SiteID = ?";
        params.push(site);
    }

    console.log('Final query:', transactionQuery);
    console.log('Query params:', params);

    db.query(transactionQuery, params, (err, transactions) => {
        if (err) {
            console.error('Error retrieving transactions for comparison:', err);
            return res.status(500).json({ error: 'Failed to retrieve transactions', details: err.message });
        }

        console.log('Query executed. Transactions retrieved:', transactions ? transactions.length : 0);
        if (!transactions || transactions.length === 0) {
            console.log('No transactions found for the given criteria');
            console.log('Query was:', transactionQuery);
            console.log('Params were:', params);
            return res.json([]);
        }

        console.log('Sample transaction:', JSON.stringify(transactions[0], null, 2));

        // Step 2: Process each transaction and break down recipes
        const productMap = new Map(); // product_code -> weight

        function allocateRecipeIngredients(recipe, weight) {
          const ingredients = [];
          for (let i = 1; i <= 10; i++) {
            const itemKey = `re_item${i}`;
            const qtyKey = `re_qty${i}`;
            if (recipe[itemKey]) {
              ingredients.push({
                product: recipe[itemKey],
                qty: Number(recipe[qtyKey]) || 0
              });
            }
          }

          const totalRecipeQty = ingredients.reduce((sum, ing) => sum + ing.qty, 0);
          if (totalRecipeQty <= 0) {
            return false;
          }

          ingredients.forEach((ingredient) => {
            const proportion = ingredient.qty / totalRecipeQty;
            const ingredientWeight = weight * proportion;
            const currentWeight = productMap.get(ingredient.product) || 0;
            productMap.set(ingredient.product, currentWeight + ingredientWeight);
          });

          return true;
        }

        let processedCount = 0;
        let totalToProcess = transactions.length;

        transactions.forEach((transaction) => {
          try {
            const prName = String(transaction.tr_Prod || '').trim();
            const weight = (Number(transaction.tr_Nett) || 0) + (Number(transaction.tr_Tnett) || 0);
            const recipeIdToken = String(transaction.tr_recipe || '').trim();
            const isRecipeTransaction = recipeIdToken !== '' && recipeIdToken !== '0';

            console.log(`Processing transaction: ${prName}, weight: ${weight}, isRecipe: ${isRecipeTransaction}`);

            if (!prName) {
              processedCount++;
              if (processedCount === totalToProcess) {
                sendResults();
              }
              return;
            }

            if (!isRecipeTransaction) {
              const currentWeight = productMap.get(prName) || 0;
              productMap.set(prName, currentWeight + weight);
              processedCount++;
              if (processedCount === totalToProcess) {
                sendResults();
              }
              return;
            }

            const recipeHistoryQuery = `
              SELECT *
              FROM tblRecipeHistory
              WHERE
                (TRIM(re_name) = TRIM(?) OR TRIM(re_code) = TRIM(?))
                AND re_dateCreated <= ?
              ORDER BY re_dateCreated DESC, ID DESC
              LIMIT 1
            `;

            db.query(recipeHistoryQuery, [prName, prName, transaction.tr_Sdate], (err, recipeHistory) => {
              try {
                if (err) {
                  console.error(`Error getting recipe history for ${prName}:`, err);
                  processedCount++;
                  if (processedCount === totalToProcess) {
                    sendResults();
                  }
                  return;
                }

                const resolvedRecipe = recipeHistory && recipeHistory.length > 0 ? recipeHistory[0] : null;
                if (resolvedRecipe) {
                  const allocated = allocateRecipeIngredients(resolvedRecipe, weight);
                  if (!allocated) {
                    const currentWeight = productMap.get(prName) || 0;
                    productMap.set(prName, currentWeight + weight);
                  }
                  processedCount++;
                  if (processedCount === totalToProcess) {
                    sendResults();
                  }
                  return;
                }

                const latestHistoryQuery = `
                  SELECT *
                  FROM tblRecipeHistory
                  WHERE (TRIM(re_name) = TRIM(?) OR TRIM(re_code) = TRIM(?))
                  ORDER BY re_dateCreated DESC, ID DESC
                  LIMIT 1
                `;

                db.query(latestHistoryQuery, [prName, prName], (latestErr, latestHistory) => {
                  try {
                    if (latestErr) {
                      console.error(`Error getting latest recipe history for ${prName}:`, latestErr);
                      processedCount++;
                      if (processedCount === totalToProcess) {
                        sendResults();
                      }
                      return;
                    }

                    if (latestHistory && latestHistory.length > 0) {
                      const allocated = allocateRecipeIngredients(latestHistory[0], weight);
                      if (!allocated) {
                        const currentWeight = productMap.get(prName) || 0;
                        productMap.set(prName, currentWeight + weight);
                      }
                      processedCount++;
                      if (processedCount === totalToProcess) {
                        sendResults();
                      }
                      return;
                    }

                    const fallbackQuery = `
                      SELECT *
                      FROM tblRecipe
                      WHERE
                        (TRIM(re_name) = TRIM(?) OR TRIM(re_code) = TRIM(?))
                        AND (re_IsDeleted = 0 OR re_IsDeleted IS NULL)
                      LIMIT 1
                    `;

                    db.query(fallbackQuery, [prName, prName], (fallbackErr, recipeFallback) => {
                      try {
                        if (fallbackErr) {
                          console.error(`Error getting fallback recipe for ${prName}:`, fallbackErr);
                          processedCount++;
                          if (processedCount === totalToProcess) {
                            sendResults();
                          }
                          return;
                        }

                        if (recipeFallback && recipeFallback.length > 0) {
                          const allocated = allocateRecipeIngredients(recipeFallback[0], weight);
                          if (!allocated) {
                            const currentWeight = productMap.get(prName) || 0;
                            productMap.set(prName, currentWeight + weight);
                          }
                        } else {
                          const currentWeight = productMap.get(prName) || 0;
                          productMap.set(prName, currentWeight + weight);
                        }

                        processedCount++;
                        if (processedCount === totalToProcess) {
                          sendResults();
                        }
                      } catch (e) {
                        console.error('Error in fallback recipe processing:', e);
                        processedCount++;
                        if (processedCount === totalToProcess) {
                          sendResults();
                        }
                      }
                    });
                  } catch (e) {
                    console.error('Error in latest history processing:', e);
                    processedCount++;
                    if (processedCount === totalToProcess) {
                      sendResults();
                    }
                  }
                });
              } catch (e) {
                console.error('Error in recipe history processing:', e);
                processedCount++;
                if (processedCount === totalToProcess) {
                  sendResults();
                }
              }
            });
          } catch (e) {
            console.error('Error processing transaction:', e);
            processedCount++;
            if (processedCount === totalToProcess) {
              sendResults();
            }
          }
        });

        function sendResults() {
            const results = Array.from(productMap.entries()).map(([pr_Code, weight]) => ({
                pr_Code,
                weight: Math.round(weight * 100) / 100
            })).sort((a, b) => a.pr_Code.localeCompare(b.pr_Code));
            console.log('Sending results:', results.length, 'products');
            res.json(results);
        }
    });
});




//**********************************************PRODUCTS */

//********************** */
//*** STOCK CATEGORIES */
//********************** */

apiRoutes.get('/stockCategories', (req, res) => {
  const query = `
    SELECT Category_ID, Category_Name
    FROM tblStockCategory
    WHERE (Category_IsDeleted = 0 OR Category_IsDeleted IS NULL)
    ORDER BY Category_Name ASC
  `;

  db.query(query, (err, results) => {
    if (err) {
      console.error('Error retrieving stock categories:', err);
      return res.status(500).json({ error: 'Failed to retrieve stock categories' });
    }
    res.json(results || []);
  });
});

apiRoutes.post('/stockCategories', (req, res) => {
  const categoryName = String(req.body?.Category_Name || '').trim();

  if (!categoryName) {
    return res.status(400).json({ error: 'Category_Name is required' });
  }

  const checkQuery = `
    SELECT Category_ID
    FROM tblStockCategory
    WHERE UPPER(TRIM(Category_Name)) = UPPER(TRIM(?))
      AND (Category_IsDeleted = 0 OR Category_IsDeleted IS NULL)
    LIMIT 1
  `;

  db.query(checkQuery, [categoryName], (checkErr, checkResults) => {
    if (checkErr) {
      console.error('Error checking stock category:', checkErr);
      return res.status(500).json({ error: 'Failed to validate stock category' });
    }

    if (checkResults.length > 0) {
      return res.status(409).json({ error: 'Stock category already exists' });
    }

    const insertQuery = `
      INSERT INTO tblStockCategory (Category_Name, Category_IsDeleted)
      VALUES (?, 0)
    `;

    db.query(insertQuery, [categoryName], (insertErr, insertResult) => {
      if (insertErr) {
        console.error('Error inserting stock category:', insertErr);
        return res.status(500).json({ error: 'Failed to create stock category' });
      }

      res.status(201).json({ message: 'Stock category created', Category_ID: insertResult.insertId });
    });
  });
});

apiRoutes.put('/stockCategories/:id', (req, res) => {
  const categoryId = Number(req.params.id);
  const categoryName = String(req.body?.Category_Name || '').trim();

  if (!Number.isInteger(categoryId) || categoryId <= 0) {
    return res.status(400).json({ error: 'Invalid category id' });
  }

  if (!categoryName) {
    return res.status(400).json({ error: 'Category_Name is required' });
  }

  const duplicateQuery = `
    SELECT Category_ID
    FROM tblStockCategory
    WHERE UPPER(TRIM(Category_Name)) = UPPER(TRIM(?))
      AND Category_ID <> ?
      AND (Category_IsDeleted = 0 OR Category_IsDeleted IS NULL)
    LIMIT 1
  `;

  db.query(duplicateQuery, [categoryName, categoryId], (dupErr, dupResults) => {
    if (dupErr) {
      console.error('Error checking duplicate stock category:', dupErr);
      return res.status(500).json({ error: 'Failed to validate stock category name' });
    }

    if (dupResults.length > 0) {
      return res.status(409).json({ error: 'Stock category already exists' });
    }

    const updateQuery = `
      UPDATE tblStockCategory
      SET Category_Name = ?
      WHERE Category_ID = ?
      LIMIT 1
    `;

    db.query(updateQuery, [categoryName, categoryId], (updateErr, updateResult) => {
      if (updateErr) {
        console.error('Error updating stock category:', updateErr);
        return res.status(500).json({ error: 'Failed to update stock category' });
      }

      if (updateResult.affectedRows === 0) {
        return res.status(404).json({ error: 'Stock category not found' });
      }

      res.json({ message: 'Stock category updated' });
    });
  });
});

apiRoutes.delete('/stockCategories/:id', (req, res) => {
  const categoryId = Number(req.params.id);

  if (!Number.isInteger(categoryId) || categoryId <= 0) {
    return res.status(400).json({ error: 'Invalid category id' });
  }

  const deleteQuery = `
    UPDATE tblStockCategory
    SET Category_IsDeleted = 1
    WHERE Category_ID = ?
    LIMIT 1
  `;

  db.query(deleteQuery, [categoryId], (deleteErr, deleteResult) => {
    if (deleteErr) {
      console.error('Error deleting stock category:', deleteErr);
      return res.status(500).json({ error: 'Failed to delete stock category' });
    }

    if (deleteResult.affectedRows === 0) {
      return res.status(404).json({ error: 'Stock category not found' });
    }

    res.json({ message: 'Stock category deleted' });
  });
});

// Get all prods
apiRoutes.get('/getProds', (req, res) => {
    const query = `
    SELECT p.*, c.Category_Name AS pr_CategoryName
    FROM tblProduct p
    LEFT JOIN tblStockCategory c ON p.pr_CategoryId = c.Category_ID AND (c.Category_IsDeleted = 0 OR c.Category_IsDeleted IS NULL)
        LEFT JOIN tblSites s ON p.pr_Site = s.Site_Name
        WHERE (p.pr_IsDeleted = 0 OR p.pr_IsDeleted IS NULL)
        AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)`;
    db.query(query, (err, results) => {
        if (err) {
            console.error('Error retrieving prods:', err);
            return res.status(500).send({ error: 'Failed to retrieve prods' });
        }
        res.json(results);
    });
});
// Sync products - Get products modified since a timestamp for a specific site
apiRoutes.get('/products/sync', (req, res) => {
    const { since, site } = req.query;

    if (!since) {
        return res.status(400).json({ error: 'Missing required parameter: since' });
    }

    if (!site) {
        return res.status(400).json({ error: 'Missing required parameter: site' });
    }

    // Normalize timestamp (handle both URL encoded and 'T' separator)
    const normalizedSince = since.replace(/T|\+/g, ' ');

    const query = `
        SELECT p.* FROM tblProduct p
        LEFT JOIN tblSites s ON p.pr_Site = s.Site_Name
        WHERE p.pr_LastModified > ? 
        AND p.pr_Site = ?
        AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
        ORDER BY p.pr_LastModified ASC
    `;

    db.query(query, [normalizedSince, site], (err, results) => {
        if (err) {
            console.error('Error retrieving products sync:', err);
            return res.status(500).json({ error: 'Failed to retrieve products sync', details: err.message });
        }

        const response = {
            lastSync: new Date().toISOString().slice(0, 19).replace('T', ' '),
            count: results.length,
            products: results
        };

        res.json(response);
    });
});

// Get products by site
apiRoutes.get('/getProdsBySite/:site', (req, res) => {
    const { site } = req.params;

    if (!site) {
        return res.status(400).json({ error: 'Missing required parameter: site' });
    }

    const query = `
      SELECT p.*, c.Category_Name AS pr_CategoryName
      FROM tblProduct p
      LEFT JOIN tblStockCategory c ON p.pr_CategoryId = c.Category_ID AND (c.Category_IsDeleted = 0 OR c.Category_IsDeleted IS NULL)
        LEFT JOIN tblSites s ON p.pr_Site = s.Site_Name
        WHERE p.pr_Site = ? 
        AND (p.pr_IsDeleted = 0 OR p.pr_IsDeleted IS NULL)
        AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)`;

    db.query(query, [site], (err, results) => {
        if (err) {
            console.error('Error retrieving products by site:', err);
            return res.status(500).send({ error: 'Failed to retrieve products by site' });
        }

        res.json(results);
    });
});

//14/08/2025 added pr_site
apiRoutes.post('/addProd', (req, res) => {
    console.log('Body received:', req.body);

  const { pr_Code, pr_Name, pr_Details, pr_Date, pr_Recipe, pr_Measurement, pr_Site, pr_CategoryId } = req.body;

    if (!pr_Code || !pr_Name) {
        return res.status(400).json({ error: 'Missing required fields: pr_Code or pr_Name' });
    }

  const normalizedCategoryId = pr_CategoryId === null || pr_CategoryId === undefined || pr_CategoryId === ''
    ? null
    : Number(pr_CategoryId);

  if (normalizedCategoryId !== null && !Number.isInteger(normalizedCategoryId)) {
    return res.status(400).json({ error: 'pr_CategoryId must be a valid integer or null' });
  }

    const insertQuery = `
        INSERT INTO tblProduct (
      pr_Code, pr_Name, pr_Details, pr_Date, pr_Recipe, pr_Measurement, pr_Site, pr_CategoryId, pr_IsDeleted, pr_LastModified
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, NOW())
    `;

  db.query(insertQuery, [pr_Code, pr_Name, pr_Details, pr_Date, pr_Recipe, pr_Measurement, pr_Site, normalizedCategoryId], (err) => {
        if (err) {
            console.error('Insert failed:', err);
            return res.status(500).json({ error: 'Insert failed', details: err });
        }

        res.json({ message: 'Product inserted successfully' });
    });
});

// Update a product by ID
apiRoutes.put('/updateProd/:id', (req, res) => {
    console.log('Update body received:', req.body);

    const { id } = req.params;
  const { pr_Code, pr_Name, pr_Details, pr_Date, pr_Recipe, pr_Measurement, pr_Site, pr_CategoryId } = req.body;

    if (!pr_Code || !pr_Name) {
        return res.status(400).json({ error: 'Missing required fields: pr_Code or pr_Name' });
    }

  const normalizedCategoryId = pr_CategoryId === null || pr_CategoryId === undefined || pr_CategoryId === ''
    ? null
    : Number(pr_CategoryId);

  if (normalizedCategoryId !== null && !Number.isInteger(normalizedCategoryId)) {
    return res.status(400).json({ error: 'pr_CategoryId must be a valid integer or null' });
  }

    const updateQuery = `
        UPDATE tblProduct
        SET pr_Code = ?, pr_Name = ?, pr_Details = ?, pr_Date = ?, pr_Recipe = ?, pr_Measurement = ?, pr_Site = ?, pr_CategoryId = ?, pr_LastModified = NOW()
        WHERE pr_Code = ?
    `;

    db.query(updateQuery, [pr_Code, pr_Name, pr_Details, pr_Date, pr_Recipe, pr_Measurement, pr_Site, normalizedCategoryId, id], (err, result) => {
        if (err) {
            console.error('Update failed:', err);
            return res.status(500).json({ error: 'Update failed', details: err });
        }

        if (result.affectedRows === 0) {
            return res.status(404).json({ error: 'Product not found' });
        }

        res.json({ message: 'Product updated successfully' });
    });
});

apiRoutes.get('/customer-net', (req, res) => {
    const { startDate, endDate, site } = req.query;
    console.log(startDate, endDate, site);

    if (!startDate || !endDate) {
        return res.status(400).send({ error: 'startDate and endDate are required' });
    }

    let query = `
        SELECT tr_Cust AS CustomerName, 
               SUM(COALESCE(tr_Nett, 0) + COALESCE(tr_Tnett, 0)) AS TotalNett, 
           TRIM(tr_Prod) AS RecipeID,
           TRIM(tr_Prod) AS RecipeName
        FROM tblTransaction
        WHERE tr_Sdate BETWEEN ? AND ?
          AND tr_Cust IS NOT NULL AND tr_Cust <> ''
          AND TRIM(COALESCE(CAST(tr_recipe AS CHAR), '')) <> ''
          AND TRIM(COALESCE(CAST(tr_recipe AS CHAR), '')) <> '0'
          AND tr_Prod IS NOT NULL AND TRIM(tr_Prod) <> ''
    `;

    const params = [startDate, endDate];

    if (site) {
        query += ' AND tr_SiteID = ?';
        params.push(site);
    }

    query += `
      GROUP BY
        tr_Cust,
        UPPER(REPLACE(REPLACE(TRIM(tr_Prod), ' ', ''), CHAR(160), ''))
    `;

    db.query(query, params, (err, results) => {
        if (err) {
            console.error('Error retrieving customer net data:', err);
            return res.status(500).send({ error: 'Failed to retrieve customer net data' });
        }

        res.json(results);
    });
});


apiRoutes.get('/recipe-name', (req, res) => {
    const { id, name, site, transactionDate } = req.query;
   console.log('REHIS ', id, name, site, transactionDate);

    const lookupValue = String(name || id || '').trim();
    if (!lookupValue) {
        return res.status(400).send({ error: 'Recipe identifier or name is required' });
    }

    let query = `
      SELECT re_name
      FROM tblRecipeHistory
      WHERE (TRIM(re_code) = TRIM(?) OR TRIM(re_name) = TRIM(?))
    `;
    const params = [lookupValue, lookupValue];

    if (transactionDate) {
      query += ' AND re_dateCreated <= ?';
      params.push(transactionDate);
    }

    query += ' ORDER BY re_dateCreated DESC, ID DESC LIMIT 1';

    db.query(query, params, (err, results) => {
        if (err) {
            console.error('Error fetching recipe name:', err);
            return res.status(500).send({ error: 'Failed to fetch recipe name' });
        }

        if (results.length === 0) {
            return res.status(404).send({ error: 'Recipe not found' });
        }

        res.send({ name: results[0].re_name });
    });
});


apiRoutes.post('/recipes-by-id', (req, res) => {
    const { recipeIds, site, transactionDate } = req.body;

    if (!Array.isArray(recipeIds) || recipeIds.length === 0) {
        return res.status(400).send({ error: 'recipeIds must be a non-empty array' });
    }

    const placeholders = recipeIds.map(() => '?').join(',');
    let query = `
        SELECT * FROM tblRecipeHistory
        WHERE (re_code IN(${placeholders}) OR re_name IN(${placeholders}))
    `;
    const params = [...recipeIds, ...recipeIds];

    if (transactionDate) {
      query += ' AND re_dateCreated <= ?';
      params.push(transactionDate);
    }

    query += ' ORDER BY re_dateCreated DESC, ID DESC';

    db.query(query, params, (err, results) => {
        if (err) {
            console.error('Error retrieving recipes:', err);
            return res.status(500).send({ error: 'Failed to retrieve recipes' });
        }

        res.json(results);
    });
});


//********************** */
//***USER LOGIN ENDPOINT */
//********************** */
// Secure login endpoint
apiRoutes.post('/login', (req, res) => {
    const { username, password } = req.body;
    if (!username || !password) {
        return res.status(400).json({ error: 'Username and password required.' });
    }
    const query = 'SELECT us_Name, us_Role, us_Application FROM tblUsers WHERE us_Name = ? AND us_Pass = ? LIMIT 1';
    db.query(query, [username, password], (err, results) => {
        if (err) {
            console.error('Error during login:', err);
            return res.status(500).json({ error: 'Login failed.' });
        }
        if (results.length === 0) {
            return res.status(401).json({ error: 'Invalid username or password.' });
        }
        const user = results[0];
        // Only allow Cloud or All application users
        if (user.us_Application !== 'Cloud' && user.us_Application !== 'All') {
            return res.status(403).json({ error: 'Access denied. Your account is not enabled for Cloud access.' });
        }
        // Return only safe user info in expected format
        res.json({ username: user.us_Name, role: user.us_Role, message: 'Login successful' });
    });
});


//********************************************************************************* MANAGE HAULIERS *********************************************************/

// Add new haulier
apiRoutes.post('/addhaulier', (req, res) => {
    const { ha_Code, ha_Name } = req.body;

    const checkQuery = 'SELECT * FROM tblHauliers WHERE ha_Code = ?';
    db.query(checkQuery, [ha_Code], (err, results) => {
        if (err) {
            console.error('Error checking for existing haulier code:', err);
            return res.status(500).send({ error: 'Failed to check for existing haulier code' });
        }

        if (results.length > 0) {
            return res.status(400).json({ error: 'Haulier code already exists!' });
        }

        const insertQuery = `
            INSERT INTO tblHauliers (
                ha_Code, ha_Name, ha_IsDeleted, ha_LastModified
            ) VALUES (?, ?, 0, NOW())
        `;
        db.query(insertQuery, [ha_Code, ha_Name], (err) => {
            if (err) {
                console.error('Error inserting haulier:', err);
                return res.status(500).send({ error: 'Failed to insert haulier' });
            }

            res.json({ message: 'Haulier added successfully.' });
        });
    });
});

// DELETE haulier by code
apiRoutes.delete('/deletehaulier/:code', (req, res) => {
    const haulierCode = req.params.code;

    const deleteQuery = 'UPDATE tblHauliers SET ha_IsDeleted = 1, ha_LastModified = NOW() WHERE ha_Code = ?';
    db.query(deleteQuery, [haulierCode], (err, result) => {
        if (err) {
            console.error('❌ Error deleting haulier:', err);
            return res.status(500).json({ error: 'Failed to delete haulier' });
        }

        if (result.affectedRows === 0) {
            return res.status(404).json({ error: 'Haulier not found' });
        }

        res.json({ message: '✅ Haulier deleted successfully' });
    });
});

// Sync hauliers - Get hauliers modified since a timestamp for a specific site
apiRoutes.get('/hauliers/sync', (req, res) => {
    const { since } = req.query;

    if (!since) {
        return res.status(400).json({ error: 'Missing required parameter: since' });
    }

    // Normalize timestamp (handle both URL encoded and 'T' separator)
    const normalizedSince = since.replace(/T|\+/g, ' ');

    const query = `
        SELECT * FROM tblHauliers 
        WHERE ha_LastModified > ?
        ORDER BY ha_LastModified ASC
    `;

    db.query(query, [normalizedSince], (err, results) => {
        if (err) {
            console.error('Error retrieving hauliers sync:', err);
            return res.status(500).json({ error: 'Failed to retrieve hauliers sync', details: err.message });
        }

        const response = {
            lastSync: new Date().toISOString().slice(0, 19).replace('T', ' '),
            count: results.length,
            hauliers: results
        };

        res.json(response);
    });
});

// Get all hauliers
apiRoutes.get('/hauliers', (req, res) => {
    const query = 'SELECT * FROM tblHauliers WHERE ha_IsDeleted = 0 OR ha_IsDeleted IS NULL ORDER BY ha_Name ASC';
    db.query(query, (err, results) => {
        if (err) {
            console.error('Error retrieving hauliers:', err);
            return res.status(500).send({ error: 'Failed to retrieve hauliers' });
        }
        res.json(results);
    });
});







/***********************
 * ***************************************
 * Manage Drivers
 * 14/08/2025
 * ***************************************
*************************/
// Sync drivers - Get drivers modified since a timestamp
apiRoutes.get('/drivers/sync', (req, res) => {
    const { since } = req.query;

    if (!since) {
        return res.status(400).json({ error: 'Missing required parameter: since' });
    }

    // Normalize timestamp (handle both URL encoded and 'T' separator)
    const normalizedSince = since.replace(/T|\+/g, ' ');

    const query = `
        SELECT * FROM tblDrivers 
        WHERE dr_LastModified > ?
        ORDER BY dr_LastModified ASC
    `;

    db.query(query, [normalizedSince], (err, results) => {
        if (err) {
            console.error('Error retrieving drivers sync:', err);
            return res.status(500).json({ error: 'Failed to retrieve drivers sync', details: err.message });
        }

        const response = {
            lastSync: new Date().toISOString().slice(0, 19).replace('T', ' '),
            count: results.length,
            drivers: results
        };

        res.json(response);
    });
});

// Get all drivers
apiRoutes.get('/getDrivers', (req, res) => {
    const query = 'SELECT * FROM tblDrivers WHERE dr_IsDeleted = 0 OR dr_IsDeleted IS NULL';
    db.query(query, (err, results) => {
        if (err) {
            console.error('Error retrieving drivers:', err);
            return res.status(500).send({ error: 'Failed to retrieve drivers' });
        }
        res.json(results);
    });
});

// Add a new driver
apiRoutes.post('/addDriver', (req, res) => {
    console.log('Body received:', req.body);

    const { FullName } = req.body;

    if (!FullName) {
        return res.status(400).json({ error: 'Missing required field: FullName' });
    }

    const insertQuery = `INSERT INTO tblDrivers (FullName, dr_IsDeleted, dr_LastModified) VALUES (?, 0, NOW())`;

    db.query(insertQuery, [FullName], (err) => {
        if (err) {
            console.error('Insert failed:', err);
            return res.status(500).json({ error: 'Insert failed', details: err });
        }

        res.json({ message: 'Driver inserted successfully' });
    });
});

// Delete a driver by ID
apiRoutes.delete('/deleteDriver/:id', (req, res) => {
    const { id } = req.params;

    if (!id) {
        return res.status(400).json({ error: 'Missing required parameter: id' });
    }

    const deleteQuery = `UPDATE tblDrivers SET dr_IsDeleted = 1, dr_LastModified = NOW() WHERE ID = ?`;

    db.query(deleteQuery, [id], (err, result) => {
        if (err) {
            console.error('Delete failed:', err);
            return res.status(500).json({ error: 'Delete failed', details: err });
        }

        if (result.affectedRows === 0) {
            return res.status(404).json({ error: 'Driver not found' });
        }

        res.json({ message: 'Driver deleted successfully' });
    });
});


/***********************
 * ***************************************
 * Manage Vehicle Preloading
 * 14/08/2025
 * ***************************************
*************************/
// Sync vehicles - Get vehicles modified since a timestamp
apiRoutes.get('/vehicles/sync', (req, res) => {
    const { since } = req.query;

    if (!since) {
        return res.status(400).json({ error: 'Missing required parameter: since' });
    }

    // Normalize timestamp (handle both URL encoded and 'T' separator)
    const normalizedSince = since.replace(/T|\+/g, ' ');

    const query = `
        SELECT * FROM tblVehicle 
        WHERE ve_LastModified > ?
        ORDER BY ve_LastModified ASC
    `;

    db.query(query, [normalizedSince], (err, results) => {
        if (err) {
            console.error('Error retrieving vehicles sync:', err);
            return res.status(500).json({ error: 'Failed to retrieve vehicles sync', details: err.message });
        }

        const response = {
            lastSync: new Date().toISOString().slice(0, 19).replace('T', ' '),
            count: results.length,
            vehicles: results
        };

        res.json(response);
    });
});

// Get all vehicles
apiRoutes.get('/getVehicles', (req, res) => {
    const query = 'SELECT * FROM tblVehicle WHERE ve_IsDeleted = 0 OR ve_IsDeleted IS NULL';
    db.query(query, (err, results) => {
        if (err) {
            console.error('Error retrieving vehicles:', err);
            return res.status(500).send({ error: 'Failed to retrieve vehicles' });
        }
        res.json(results);
    });
});

// Add a new vehicle
apiRoutes.post('/addVehicle', (req, res) => {
    console.log('Body received:', req.body);

    const { ve_reg, ve_haulName, ve_driverName } = req.body;

    if (!ve_reg || !ve_haulName || !ve_driverName) {
        return res.status(400).json({ error: 'Missing required fields: ve_reg, ve_haulName, ve_driverName' });
    }

    const insertQuery = `
        INSERT INTO tblVehicle (ve_reg, ve_haulName, ve_driverName, ve_IsDeleted, ve_LastModified)
        VALUES (?, ?, ?, 0, NOW())
    `;

    db.query(insertQuery, [ve_reg, ve_haulName, ve_driverName], (err) => {
        if (err) {
            console.error('Insert failed:', err);
            return res.status(500).json({ error: 'Insert failed', details: err });
        }

        res.json({ message: 'Vehicle inserted successfully' });
    });
});

// Delete a vehicle by ID
apiRoutes.delete('/deleteVehicle/:id', (req, res) => {
    const { id } = req.params;

    if (!id) {
        return res.status(400).json({ error: 'Missing required parameter: id' });
    }

    const deleteQuery = `UPDATE tblVehicle SET ve_IsDeleted = 1, ve_LastModified = NOW() WHERE ve_Reg = ?`;

    db.query(deleteQuery, [id], (err, result) => {
        if (err) {
            console.error('Delete failed:', err);
            return res.status(500).json({ error: 'Delete failed', details: err });
        }

        if (result.affectedRows === 0) {
            return res.status(404).json({ error: 'Vehicle not found' });
        }

        res.json({ message: 'Vehicle deleted successfully' });
    });
});


//*********************************************************
//  Manage Contracts
//*********************************************************

// Create a contract
apiRoutes.post('/addContract', (req, res) => {
  console.log('Contract body received:', req.body);
  const { code, name, amount, site, client, orderNumber, distance, products } = req.body;

  if (!code || !name) return res.status(400).json({ error: 'Missing required fields: code or name' });

  const insertQuery = `
    INSERT INTO tblContract
      (ct_Code, ct_Name, ct_Amount, ct_Site, ct_Client, ct_OrderNumber, ct_Distance, ct_Products, ct_IsDeleted, ct_LastModified)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, NOW())
  `;

  db.query(
    insertQuery,
    [code, name, amount, site, client, orderNumber, distance, JSON.stringify(products || [])],
    (err) => {
      if (err) {
        console.error('Insert failed:', err);
        return res.status(500).json({ error: 'Insert failed', details: err });
      }
      res.json({ message: 'Contract inserted successfully' });
    }
  );
});

// Update a contract by code
apiRoutes.put('/updateContract/:code', (req, res) => {
  console.log('Update contract body received:', req.body);
  const { code } = req.params;
  const { name, amount, site, client, orderNumber, distance, products } = req.body;

  if (!code) return res.status(400).json({ error: 'Missing required param: code' });

  const updateQuery = `
    UPDATE tblContract
    SET ct_Name = ?, ct_Amount = ?, ct_Site = ?, ct_Client = ?, ct_OrderNumber = ?, ct_Distance = ?, ct_Products = ?, ct_LastModified = NOW()
    WHERE ct_Code = ?
  `;

  db.query(
    updateQuery,
    [name, amount, site, client, orderNumber, distance, JSON.stringify(products || []), code],
    (err, result) => {
      if (err) {
        console.error('Update failed:', err);
        return res.status(500).json({ error: 'Update failed', details: err });
      }
      if (result.affectedRows === 0) return res.status(404).json({ error: 'Contract not found' });
      res.json({ message: 'Contract updated successfully' });
    }
  );
});

// Get all contracts
apiRoutes.get('/getContracts', (_req, res) => {
  const q = `SELECT c.ct_Code AS code, c.ct_Name AS name, c.ct_Amount AS amount, c.ct_Site AS site,
                    c.ct_Client AS client, c.ct_OrderNumber AS orderNumber, c.ct_Distance AS distance, c.ct_Products AS products
             FROM tblContract c
             LEFT JOIN tblSites s ON c.ct_Site = s.Site_Name
             WHERE (c.ct_IsDeleted = 0 OR c.ct_IsDeleted IS NULL)
             AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
             ORDER BY c.ct_Name`;
  db.query(q, [], (err, rows) => {
    if (err) {
      console.error('Fetch failed:', err);
      return res.status(500).json({ error: 'Fetch failed', details: err });
    }
    // Parse products JSON safely
    const data = rows.map(r => ({ ...r, products: (() => { try { return JSON.parse(r.products || '[]'); } catch { return []; } })() }));
    res.json(data);
  });
});

// SYNC CONTRACTS - Get contracts modified after a specific timestamp
apiRoutes.get('/contracts/sync', (req, res) => {
  let { since, site } = req.query;

  if (!since) {
    return res.status(400).json({ error: 'since parameter is required (format: YYYY-MM-DD HH:MM:SS or YYYY-MM-DDTHH:MM:SS)' });
  }

  // Normalize the date format - replace T with space and handle URL encoding
  since = since.replace('T', ' ').replace(/\+/g, ' ').trim();

  // Validate date format
  const datePattern = /^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}:\d{2}$/;
  if (!datePattern.test(since)) {
    return res.status(400).json({ 
      error: 'Invalid date format. Expected: YYYY-MM-DD HH:MM:SS',
      received: since 
    });
  }

  // Handle both existing records (NULL ct_LastModified) and new records
  let query = `SELECT c.ct_Code AS code, c.ct_Name AS name, c.ct_Amount AS amount, c.ct_Site AS site, c.ct_Client AS client, c.ct_OrderNumber AS orderNumber, c.ct_Distance AS distance, c.ct_Products AS products, c.ct_IsDeleted AS isDeleted, c.ct_LastModified AS lastModified 
    FROM tblContract c
    LEFT JOIN tblSites s ON c.ct_Site = s.Site_Name
    WHERE (c.ct_LastModified > ? OR c.ct_LastModified IS NULL)
    AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)`;
  let params = [since];

  // Filter by site if provided (contracts are site-specific)
  if (site) {
    query += ' AND c.ct_Site = ?';
    params.push(site);
  }

  query += ' ORDER BY c.ct_LastModified ASC';

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error syncing contracts:', err);
      return res.status(500).send({ error: 'Failed to sync contracts', details: err.message });
    }
    
    // Parse products JSON for each contract
    const data = results.map(r => ({
      ...r,
      products: (() => { try { return JSON.parse(r.products || '[]'); } catch { return []; } })()
    }));
    
    res.json({
      timestamp: new Date().toISOString().slice(0, 19).replace('T', ' '),
      count: data.length,
      contracts: data
    });
  });
});

// Get single contract by code (optional but handy)
apiRoutes.get('/getContract/:code', (req, res) => {
  const { code } = req.params;
  const q = `SELECT c.ct_Code AS code, c.ct_Name AS name, c.ct_Amount AS amount, c.ct_Site AS site,
                    c.ct_Client AS client, c.ct_OrderNumber AS orderNumber, c.ct_Distance AS distance, c.ct_Products AS products
             FROM tblContract c
             LEFT JOIN tblSites s ON c.ct_Site = s.Site_Name
             WHERE c.ct_Code = ?
             AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)`;
  db.query(q, [code], (err, rows) => {
    if (err) {
      console.error('Fetch failed:', err);
      return res.status(500).json({ error: 'Fetch failed', details: err });
    }
    if (rows.length === 0) return res.status(404).json({ error: 'Contract not found' });
    const r = rows[0];
    try { r.products = JSON.parse(r.products || '[]'); } catch { r.products = []; }
    res.json(r);
  });
});

// Delete a contract by code (Soft Delete)
apiRoutes.delete('/deleteContract/:code', (req, res) => {
  const { code } = req.params;
  if (!code) return res.status(400).json({ error: 'Missing required parameter: code' });

  const deleteQuery = `UPDATE tblContract SET ct_IsDeleted = 1, ct_LastModified = NOW() WHERE ct_Code = ?`;
  db.query(deleteQuery, [code], (err, result) => {
    if (err) {
      console.error('Delete failed:', err);
      return res.status(500).json({ error: 'Delete failed', details: err });
    }
    if (result.affectedRows === 0) return res.status(404).json({ error: 'Contract not found' });
    res.json({ message: 'Contract deleted successfully' });
  });
});




/**
 * MANUAL TRANSACTIONS
 */
// INSERT
/*
apiRoutes.post('/manualTx', (req, res) => {
  console.log('ManualTx body received:', req.body);
  const {
    vehicle, gross, tare, nett, dateIn, dateOut, customerType,
    trailer1, trailer2, orderNumber, customerRef, temperature,
    comments, haulier, driverName, product, customer, stockpile,
    quantity, supplierDeliveryNote, sampleNo, timeOffSite, sample,
    contract, site
  } = req.body;

  if (!vehicle) return res.status(400).json({ error: 'Missing required field: vehicle' });

  const insertQuery = `
    INSERT INTO tblManualTx (
      vehicle, gross, tare, nett, dateIn, dateOut, customerType,
      trailer1, trailer2, orderNumber, customerRef, temperature,
      comments, haulier, driverName, product, customer, stockpile,
      quantity, supplierDeliveryNote, sampleNo, timeOffSite, sample,
      contract, site
    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
  `;

  const values = [
    vehicle, gross, tare, nett, dateIn, dateOut, customerType,
    trailer1, trailer2, orderNumber, customerRef, temperature,
    comments, haulier, driverName, product, customer, stockpile,
    quantity, supplierDeliveryNote, sampleNo, timeOffSite, sample,
    contract, site
  ];

  db.query(insertQuery, values, (err, result) => {
    if (err) {
      console.error('Insert failed:', err);
      return res.status(500).json({ error: 'Insert failed', details: err });
    }
    res.json({ message: 'ManualTx inserted successfully', id: result.insertId });
  });
});
*/
apiRoutes.post('/manualTx', (req, res) => {
  console.log('ManualTx body received:', req.body);
  const {
    vehicle, gross, tare, nett, dateIn, dateOut, customerType,
    trailer1, trailer2, orderNumber, customerRef, temperature,
    comments, haulier, driverName, product, customer, stockpile,
    quantity, supplierDeliveryNote, sampleNo, timeOffSite, sample,
    contract, site, type, supplier
  } = req.body;

  if (!vehicle) return res.status(400).json({ error: 'Missing required field: vehicle' });

  // Helper function to format dates to 'YYYY/MM/DD HH:mm:ss'
  const formatDate = (dateStr) => {
    if (!dateStr) return null;
    const date = new Date(dateStr);
    const year = date.getFullYear();
    const month = String(date.getMonth() + 1).padStart(2, '0');
    const day = String(date.getDate()).padStart(2, '0');
    const hours = String(date.getHours()).padStart(2, '0');
    const minutes = String(date.getMinutes()).padStart(2, '0');
    const seconds = String(date.getSeconds()).padStart(2, '0');
    return `${year}/${month}/${day} ${hours}:${minutes}:${seconds}`;
  };

  // Validate customer tonnage if customer is provided
  const validateAndInsert = () => {
    const insertQuery = `
      INSERT INTO tblManualTx (
        vehicle, gross, tare, nett, dateIn, dateOut, customerType,
        trailer1, trailer2, orderNumber, customerRef, temperature,
        comments, haulier, driverName, product, customer, stockpile,
        quantity, supplierDeliveryNote, sampleNo, timeOffSite, sample,
        contract, site, type, supplier
      ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    `;

    const values = [
      vehicle, gross, tare, nett, 
      formatDate(dateIn), 
      formatDate(dateOut), 
      customerType,
      trailer1, trailer2, orderNumber, customerRef, temperature,
      comments, haulier, driverName, product, customer, stockpile,
      quantity, supplierDeliveryNote, sampleNo, 
      formatDate(timeOffSite), 
      sample,
      contract, site, type, supplier
    ];

    db.query(insertQuery, values, (err, result) => {
      if (err) {
        console.error('Insert failed:', err);
        return res.status(500).json({ error: 'Insert failed', details: err });
      }
      res.json({ message: 'ManualTx inserted successfully', id: result.insertId });
    });
  };

  // Check customer tonnage if customer is selected (not supplier)
  if (customer && !supplier && nett) {
    const checkCustomerQuery = 'SELECT cu_TonsLeft FROM tblCustomer WHERE cu_Name = ? LIMIT 1';
    db.query(checkCustomerQuery, [customer], (err, results) => {
      if (err) {
        console.error('Error checking customer quantity:', err);
        return res.status(500).json({ error: 'Failed to check customer quantity' });
      }

      if (results.length === 0) {
        return res.status(400).json({ error: `Customer "${customer}" not found` });
      }

      const kgLeft = results[0].cu_TonsLeft || 0;
      const nettInKg = nett;

      if (kgLeft - nettInKg < 0) {
        return res.status(400).json({ 
          error: `Insufficient quantity! Customer "${customer}" has ${kgLeft.toFixed(2)} kg left, but this transaction requires ${nettInKg.toFixed(2)} kg.` 
        });
      }

      // Customer validation passed, now check contract if provided
      if (contract && nett) {
        const checkContractQuery = 'SELECT ct_Amount, ct_Name FROM tblContract WHERE ct_Code = ? LIMIT 1';
        db.query(checkContractQuery, [contract], (err, contractResults) => {
          if (err) {
            console.error('Error checking contract quantity:', err);
            return res.status(500).json({ error: 'Failed to check contract quantity' });
          }

          if (contractResults.length === 0) {
            return res.status(400).json({ error: `Contract "${contract}" not found` });
          }

          const contractAmount = contractResults[0].ct_Amount || 0;
          const contractName = contractResults[0].ct_Name || contract;

          if (contractAmount - nettInKg < 0) {
            return res.status(400).json({ 
              error: `Insufficient contract quantity! Contract "${contractName}" has ${contractAmount.toFixed(2)} kg left, but this transaction requires ${nettInKg.toFixed(2)} kg.` 
            });
          }

          // Both validations passed, proceed with insert
          validateAndInsert();
        });
      } else {
        // No contract to validate, proceed with insert
        validateAndInsert();
      }
    });
  } else if (contract && nett && !customer) {
    // Only contract validation needed (no customer selected)
    const checkContractQuery = 'SELECT ct_Amount, ct_Name FROM tblContract WHERE ct_Code = ? LIMIT 1';
    db.query(checkContractQuery, [contract], (err, contractResults) => {
      if (err) {
        console.error('Error checking contract quantity:', err);
        return res.status(500).json({ error: 'Failed to check contract quantity' });
      }

      if (contractResults.length === 0) {
        return res.status(400).json({ error: `Contract "${contract}" not found` });
      }

      const contractAmount = contractResults[0].ct_Amount || 0;
      const contractName = contractResults[0].ct_Name || contract;
      const nettInKg = nett;

      if (contractAmount - nettInKg < 0) {
        return res.status(400).json({ 
          error: `Insufficient contract quantity! Contract "${contractName}" has ${contractAmount.toFixed(2)} kg left, but this transaction requires ${nettInKg.toFixed(2)} kg.` 
        });
      }

      // Contract validation passed, proceed with insert
      validateAndInsert();
    });
  } else {
    // No customer or contract validation needed, proceed with insert
    validateAndInsert();
  }
});




// GET records where siteSynced IS NULL and site = ?
apiRoutes.get('/manualTx/site/:site', (req, res) => {
  const selectQuery = `
    SELECT * FROM tblManualTx
    WHERE siteSynced IS NULL AND site = ?
  `;

  db.query(selectQuery, [req.params.site], (err, rows) => {
    if (err) {
      console.error('Fetch failed:', err);
      return res.status(500).json({ error: 'Fetch failed', details: err });
    }
    if (!rows.length) {
      return res.status(404).json({ message: 'No unsynced records found for this site' });
    }
    res.json({ count: rows.length, items: rows });
  });
});

// UPDATE siteSynced to 'Yes' by id
apiRoutes.put('/manualTx/setsync/:id', (req, res) => {
  const updateQuery = `
    UPDATE tblManualTx
    SET siteSynced = 'Yes'
    WHERE id = ?
  `;

  db.query(updateQuery, [req.params.id], (err, result) => {
    if (err) {
      console.error('Update failed:', err);
      return res.status(500).json({ error: 'Update failed', details: err });
    }

    if (result.affectedRows === 0) {
      return res.status(404).json({ message: 'ManualTx record not found' });
    }

    res.json({ message: 'ManualTx updated successfully', id: req.params.id });
  });
});


//********************** */
//*** REPORT ENDPOINTS *** */
//********************** */

// Customer Summary Report - Get total tonnage by customer within time frame
apiRoutes.get('/report/customerSummary', (req, res) => {
  const { startDate, endDate, site } = req.query;

  if (!startDate || !endDate) {
    return res.status(400).json({ error: 'Missing required parameters: startDate or endDate' });
  }

  // Keep incoming date parts as-is to avoid UTC timezone shifts.
  const startDatePart = String(startDate).split(' ')[0].replace(/-/g, '/');
  const endDatePart = String(endDate).split(' ')[0].replace(/-/g, '/');

  const startDateFormatted = `${startDatePart} 00:00:00`;
  const endDateFormatted = `${endDatePart} 23:59:59`;

  let query = `
    SELECT 
      t.tr_Cust as customer_name,
      COUNT(*) as transaction_count,
      SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) as total_tonnage_kg,
      ROUND(SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) / 1000, 2) as total_tonnage_tons,
      MIN(t.tr_Sdate) as first_transaction,
      MAX(t.tr_Sdate) as last_transaction
    FROM tblTransaction t
    LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
    WHERE DATE(t.tr_Sdate) BETWEEN DATE(?) AND DATE(?)
    AND (t.tr_Cust IS NOT NULL AND t.tr_Cust != '')
    AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
  `;
  
  let params = [startDateFormatted, endDateFormatted];
  
  if (site && site !== '') {
    query += ' AND t.tr_SiteID = ?';
    params.push(site);
  }
  
  query += ' GROUP BY t.tr_Cust ORDER BY total_tonnage_tons DESC';

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error retrieving customer summary:', err);
      return res.status(500).send({ error: 'Failed to retrieve customer summary', details: err.message });
    }
    res.json(results);
  });
});

// Customer Summary Report - Get recipe breakdown for a specific customer within time frame
apiRoutes.get('/report/customerSummary/recipes', (req, res) => {
  const { startDate, endDate, customer, site } = req.query;

  if (!startDate || !endDate || !customer) {
    return res.status(400).json({ error: 'Missing required parameters: startDate, endDate or customer' });
  }

  // Keep incoming date parts as-is to avoid UTC timezone shifts.
  const startDatePart = String(startDate).split(' ')[0].replace(/-/g, '/');
  const endDatePart = String(endDate).split(' ')[0].replace(/-/g, '/');

  const startDateFormatted = `${startDatePart} 00:00:00`;
  const endDateFormatted = `${endDatePart} 23:59:59`;

  let query = `
    SELECT
      MAX(grouped.recipe_name) as recipe_name,
      MIN(grouped.recipe_code) as recipe_code,
      COUNT(*) as transaction_count,
      SUM(grouped.tr_Nett) as total_tonnage_kg,
      ROUND(SUM(grouped.tr_Nett) / 1000, 2) as total_tonnage_tons,
      MIN(grouped.tr_Sdate) as first_transaction,
      MAX(grouped.tr_Sdate) as last_transaction
    FROM (
      SELECT
        (COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) as tr_Nett,
        t.tr_Sdate,
        TRIM(t.tr_Prod) as recipe_code,
        COALESCE(
          NULLIF(
            TRIM(
              (
                SELECT rh.re_name
                FROM tblRecipeHistory rh
                WHERE
                  (TRIM(rh.re_name) = TRIM(t.tr_Prod) OR TRIM(rh.re_code) = TRIM(t.tr_Prod))
                  AND rh.re_dateCreated <= t.tr_Sdate
                ORDER BY rh.re_dateCreated DESC, rh.ID DESC
                LIMIT 1
              )
            ),
            ''
          ),
          NULLIF(TRIM(t.tr_Prod), ''),
          'Unknown Recipe'
        ) as recipe_name,
        UPPER(
          REPLACE(
            REPLACE(
              TRIM(
                COALESCE(
                  NULLIF(
                    TRIM(
                      (
                        SELECT rh.re_name
                        FROM tblRecipeHistory rh
                        WHERE
                          (TRIM(rh.re_name) = TRIM(t.tr_Prod) OR TRIM(rh.re_code) = TRIM(t.tr_Prod))
                          AND rh.re_dateCreated <= t.tr_Sdate
                        ORDER BY rh.re_dateCreated DESC, rh.ID DESC
                        LIMIT 1
                      )
                    ),
                    ''
                  ),
                  NULLIF(TRIM(t.tr_Prod), ''),
                  'Unknown Recipe'
                )
              ),
              ' ',
              ''
            ),
            CHAR(160),
            ''
          )
        ) as recipe_group_key
      FROM tblTransaction t
      LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
      WHERE DATE(t.tr_Sdate) BETWEEN DATE(?) AND DATE(?)
        AND t.tr_Cust = ?
        AND TRIM(COALESCE(CAST(t.tr_recipe AS CHAR), '')) <> ''
        AND TRIM(COALESCE(CAST(t.tr_recipe AS CHAR), '')) <> '0'
        AND (t.tr_Prod IS NOT NULL AND TRIM(t.tr_Prod) <> '')
        AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
  `;

  const params = [startDateFormatted, endDateFormatted, customer];

  if (site && site !== '') {
    query += ' AND t.tr_SiteID = ?';
    params.push(site);
  }

  query += `
      ) grouped
      GROUP BY grouped.recipe_group_key
      ORDER BY total_tonnage_tons DESC
  `;

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error retrieving customer recipe summary:', err);
      return res.status(500).send({ error: 'Failed to retrieve customer recipe summary', details: err.message });
    }

    res.json(results);
  });
});

// Haulier Summary Report - Get total tonnage by haulier within time frame
apiRoutes.get('/report/haulierSummary', (req, res) => {
  const { startDate, endDate, site } = req.query;

  if (!startDate || !endDate) {
    return res.status(400).json({ error: 'Missing required parameters: startDate or endDate' });
  }

  const startDatePart = String(startDate).split(' ')[0].replace(/-/g, '/');
  const endDatePart = String(endDate).split(' ')[0].replace(/-/g, '/');

  const startDateFormatted = `${startDatePart} 00:00:00`;
  const endDateFormatted = `${endDatePart} 23:59:59`;

  let query = `
    SELECT 
      t.tr_Haul as haulier_name,
      COUNT(*) as transaction_count,
      SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) as total_tonnage_kg,
      ROUND(SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) / 1000, 2) as total_tonnage_tons,
      MIN(t.tr_Sdate) as first_transaction,
      MAX(t.tr_Sdate) as last_transaction
    FROM tblTransaction t
    LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
    WHERE DATE(t.tr_Sdate) BETWEEN DATE(?) AND DATE(?)
    AND (t.tr_Haul IS NOT NULL AND t.tr_Haul != '')
    AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
  `;
  
  let params = [startDateFormatted, endDateFormatted];
  
  if (site && site !== '') {
    query += ' AND t.tr_SiteID = ?';
    params.push(site);
  }
  
  query += ' GROUP BY t.tr_Haul ORDER BY total_tonnage_tons DESC';

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error retrieving haulier summary:', err);
      return res.status(500).send({ error: 'Failed to retrieve haulier summary', details: err.message });
    }
    res.json(results);
  });
});

apiRoutes.get('/report/haulierSummary/products', (req, res) => {
  const { startDate, endDate, site, haulier } = req.query;

  if (!startDate || !endDate || !haulier) {
    return res.status(400).json({ error: 'Missing required parameters: startDate, endDate or haulier' });
  }

  const startDatePart = String(startDate).split(' ')[0].replace(/-/g, '/');
  const endDatePart = String(endDate).split(' ')[0].replace(/-/g, '/');

  const startDateFormatted = `${startDatePart} 00:00:00`;
  const endDateFormatted = `${endDatePart} 23:59:59`;

  let query = `
    SELECT
      t.tr_Prod as product_name,
      COUNT(*) as transaction_count,
      SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) as total_tonnage_kg,
      ROUND(SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) / 1000, 2) as total_tonnage_tons,
      MIN(t.tr_Sdate) as first_transaction,
      MAX(t.tr_Sdate) as last_transaction
    FROM tblTransaction t
    LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
    WHERE DATE(t.tr_Sdate) BETWEEN DATE(?) AND DATE(?)
    AND t.tr_Haul = ?
    AND (t.tr_Prod IS NOT NULL AND t.tr_Prod != '')
    AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
  `;

  const params = [startDateFormatted, endDateFormatted, haulier];

  if (site && site !== '') {
    query += ' AND t.tr_SiteID = ?';
    params.push(site);
  }

  query += ' GROUP BY t.tr_Prod ORDER BY total_tonnage_tons DESC';

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error retrieving haulier product summary:', err);
      return res.status(500).send({ error: 'Failed to retrieve haulier product summary', details: err.message });
    }
    res.json(results);
  });
});

// Supplier Summary Report - Get total tonnage by supplier within time frame
apiRoutes.get('/report/supplierSummary', (req, res) => {
  const { startDate, endDate, site } = req.query;

  if (!startDate || !endDate) {
    return res.status(400).json({ error: 'Missing required parameters: startDate or endDate' });
  }

  const startDatePart = String(startDate).split(' ')[0].replace(/-/g, '/');
  const endDatePart = String(endDate).split(' ')[0].replace(/-/g, '/');

  const startDateFormatted = `${startDatePart} 00:00:00`;
  const endDateFormatted = `${endDatePart} 23:59:59`;

  let query = `
    SELECT 
      t.tr_Supplier as supplier_name,
      COUNT(*) as transaction_count,
      SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) as total_tonnage_kg,
      ROUND(SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) / 1000, 2) as total_tonnage_tons,
      MIN(t.tr_Sdate) as first_transaction,
      MAX(t.tr_Sdate) as last_transaction
    FROM tblTransaction t
    LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
    WHERE DATE(t.tr_Sdate) BETWEEN DATE(?) AND DATE(?)
    AND (t.tr_Supplier IS NOT NULL AND t.tr_Supplier != '')
    AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
  `;
  
  let params = [startDateFormatted, endDateFormatted];
  
  if (site && site !== '') {
    query += ' AND t.tr_SiteID = ?';
    params.push(site);
  }
  
  query += ' GROUP BY t.tr_Supplier ORDER BY total_tonnage_tons DESC';

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error retrieving supplier summary:', err);
      return res.status(500).send({ error: 'Failed to retrieve supplier summary', details: err.message });
    }
    res.json(results);
  });
});

apiRoutes.get('/report/supplierSummary/products', (req, res) => {
  const { startDate, endDate, site, supplier } = req.query;

  if (!startDate || !endDate || !supplier) {
    return res.status(400).json({ error: 'Missing required parameters: startDate, endDate or supplier' });
  }

  const startDatePart = String(startDate).split(' ')[0].replace(/-/g, '/');
  const endDatePart = String(endDate).split(' ')[0].replace(/-/g, '/');

  const startDateFormatted = `${startDatePart} 00:00:00`;
  const endDateFormatted = `${endDatePart} 23:59:59`;

  let query = `
    SELECT
      t.tr_Prod as product_name,
      COUNT(*) as transaction_count,
      SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) as total_tonnage_kg,
      ROUND(SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) / 1000, 2) as total_tonnage_tons,
      MIN(t.tr_Sdate) as first_transaction,
      MAX(t.tr_Sdate) as last_transaction
    FROM tblTransaction t
    LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
    WHERE DATE(t.tr_Sdate) BETWEEN DATE(?) AND DATE(?)
    AND t.tr_Supplier = ?
    AND (t.tr_Prod IS NOT NULL AND t.tr_Prod != '')
    AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
  `;

  const params = [startDateFormatted, endDateFormatted, supplier];

  if (site && site !== '') {
    query += ' AND t.tr_SiteID = ?';
    params.push(site);
  }

  query += ' GROUP BY t.tr_Prod ORDER BY total_tonnage_tons DESC';

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error retrieving supplier product summary:', err);
      return res.status(500).send({ error: 'Failed to retrieve supplier product summary', details: err.message });
    }
    res.json(results);
  });
});

// Product Summary Report - Get total tonnage by product (from tblProduct only) within time frame
apiRoutes.get('/report/productSummary', (req, res) => {
  const { startDate, endDate, site } = req.query;

  if (!startDate || !endDate) {
    return res.status(400).json({ error: 'Missing required parameters: startDate or endDate' });
  }

  const startDatePart = String(startDate).split(' ')[0].replace(/-/g, '/');
  const endDatePart = String(endDate).split(' ')[0].replace(/-/g, '/');

  const startDateFormatted = `${startDatePart} 00:00:00`;
  const endDateFormatted = `${endDatePart} 23:59:59`;

  let query = `
    SELECT 
      t.tr_Prod as product_name,
      COUNT(*) as transaction_count,
      SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) as total_tonnage_kg,
      ROUND(SUM(COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) / 1000, 2) as total_tonnage_tons,
      MIN(t.tr_Sdate) as first_transaction,
      MAX(t.tr_Sdate) as last_transaction
    FROM tblTransaction t
    LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
    WHERE DATE(t.tr_Sdate) BETWEEN DATE(?) AND DATE(?)
    AND (t.tr_Prod IS NOT NULL AND t.tr_Prod != '')
    AND EXISTS (
      SELECT 1
      FROM tblProduct p
      WHERE p.pr_Name = t.tr_Prod
      AND p.pr_Site = t.tr_SiteID
      AND (p.pr_IsDeleted = 0 OR p.pr_IsDeleted IS NULL)
    )
    AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
  `;
  
  let params = [startDateFormatted, endDateFormatted];
  
  if (site && site !== '') {
    query += ' AND t.tr_SiteID = ?';
    params.push(site);
  }
  
  query += ' GROUP BY t.tr_Prod ORDER BY total_tonnage_tons DESC';

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error retrieving product summary:', err);
      return res.status(500).send({ error: 'Failed to retrieve product summary', details: err.message });
    }
    res.json(results);
  });
});

// Recipe Summary Report - Get total tonnage by recipe (from tblRecipe only) within time frame
apiRoutes.get('/report/recipeSummary', (req, res) => {
  const { startDate, endDate, site } = req.query;

  if (!startDate || !endDate) {
    return res.status(400).json({ error: 'Missing required parameters: startDate or endDate' });
  }

  const startDatePart = String(startDate).split(' ')[0].replace(/-/g, '/');
  const endDatePart = String(endDate).split(' ')[0].replace(/-/g, '/');

  const startDateFormatted = `${startDatePart} 00:00:00`;
  const endDateFormatted = `${endDatePart} 23:59:59`;

  let query = `
    SELECT
      MAX(grouped.recipe_name) as recipe_name,
      MIN(grouped.recipe_code) as recipe_code,
      COUNT(*) as transaction_count,
      SUM(grouped.tr_Nett) as total_tonnage_kg,
      ROUND(SUM(grouped.tr_Nett) / 1000, 2) as total_tonnage_tons,
      MIN(grouped.tr_Sdate) as first_transaction,
      MAX(grouped.tr_Sdate) as last_transaction
    FROM (
      SELECT
        (COALESCE(t.tr_Nett, 0) + COALESCE(t.tr_Tnett, 0)) as tr_Nett,
        t.tr_Sdate,
        TRIM(t.tr_Prod) as recipe_code,
        COALESCE(
          NULLIF(
            TRIM(
              (
                SELECT rh.re_name
                FROM tblRecipeHistory rh
                WHERE
                  (TRIM(rh.re_name) = TRIM(t.tr_Prod) OR TRIM(rh.re_code) = TRIM(t.tr_Prod))
                  AND rh.re_dateCreated <= t.tr_Sdate
                ORDER BY rh.re_dateCreated DESC, rh.ID DESC
                LIMIT 1
              )
            ),
            ''
          ),
          NULLIF(TRIM(t.tr_Prod), ''),
          'Unknown Recipe'
        ) as recipe_name,
        UPPER(
          REPLACE(
            REPLACE(
              REPLACE(
                TRIM(
                  COALESCE(
                    NULLIF(
                      TRIM(
                        (
                          SELECT rh.re_name
                          FROM tblRecipeHistory rh
                          WHERE
                            (TRIM(rh.re_name) = TRIM(t.tr_Prod) OR TRIM(rh.re_code) = TRIM(t.tr_Prod))
                            AND rh.re_dateCreated <= t.tr_Sdate
                          ORDER BY rh.re_dateCreated DESC, rh.ID DESC
                          LIMIT 1
                        )
                      ),
                      ''
                    ),
                    NULLIF(TRIM(t.tr_Prod), ''),
                    'Unknown Recipe'
                  )
                ),
                ' ',
                ''
              ),
              CHAR(160),
              ''
            ),
            '-',
            ''
          )
        ) as recipe_group_key
      FROM tblTransaction t
      LEFT JOIN tblSites s ON t.tr_SiteID = s.Site_Name
      WHERE DATE(t.tr_Sdate) BETWEEN DATE(?) AND DATE(?)
      AND TRIM(COALESCE(CAST(t.tr_recipe AS CHAR), '')) <> ''
      AND TRIM(COALESCE(CAST(t.tr_recipe AS CHAR), '')) <> '0'
      AND (t.tr_Prod IS NOT NULL AND TRIM(t.tr_Prod) <> '')
      AND (s.Site_Archived = 0 OR s.Site_Archived IS NULL)
  `;
  
  let params = [startDateFormatted, endDateFormatted];
  
  if (site && site !== '') {
    query += ' AND t.tr_SiteID = ?';
    params.push(site);
  }
  
  query += `
      ) grouped
      GROUP BY grouped.recipe_group_key
      ORDER BY total_tonnage_tons DESC
  `;

  db.query(query, params, (err, results) => {
    if (err) {
      console.error('Error retrieving recipe summary:', err);
      return res.status(500).send({ error: 'Failed to retrieve recipe summary', details: err.message });
    }
    res.json(results);
  });
});


//********************** */
//*** LOG ENDPOINTS  *** */
//********************** */

// Endpoint to add log entries
apiRoutes.post('/addLog', (req, res) => {
  const { operator, action } = req.body;

  if (!operator || !action) {
    return res.status(400).json({ error: 'Missing required fields: operator or action' });
  }

  writeLog(operator, action, (err, result) => {
    if (err) {
      return res.status(500).json({ error: 'Failed to write log', details: err });
    }
    res.json({ message: 'Log entry added successfully', id: result.insertId });
  });
});

// Endpoint to get all logs
apiRoutes.get('/getLogs', (req, res) => {
  const query = 'SELECT * FROM tblLog ORDER BY Log_Time DESC';
  db.query(query, (err, results) => {
    if (err) {
      console.error('Error retrieving logs:', err);
      return res.status(500).send({ error: 'Failed to retrieve logs' });
    }
    res.json(results);
  });
});

// Endpoint to get logs by date range
apiRoutes.get('/getLogs/range', (req, res) => {
  const { startDate, endDate } = req.query;

  if (!startDate || !endDate) {
    return res.status(400).json({ error: 'Missing required parameters: startDate or endDate' });
  }

  const query = 'SELECT * FROM tblLog WHERE Log_Time BETWEEN ? AND ? ORDER BY Log_Time DESC';
  db.query(query, [startDate, endDate], (err, results) => {
    if (err) {
      console.error('Error retrieving logs:', err);
      return res.status(500).send({ error: 'Failed to retrieve logs' });
    }
    res.json(results);
  });
});

// Endpoint to get logs by operator
apiRoutes.get('/getLogs/operator/:operator', (req, res) => {
  const { operator } = req.params;

  if (!operator) {
    return res.status(400).json({ error: 'Missing required parameter: operator' });
  }

  const query = 'SELECT * FROM tblLog WHERE Log_Operator = ? ORDER BY Log_Time DESC';
  db.query(query, [operator], (err, results) => {
    if (err) {
      console.error('Error retrieving logs:', err);
      return res.status(500).send({ error: 'Failed to retrieve logs' });
    }
    res.json(results);
  });
});

// Stock Dashboard Snapshot — load saved opening/closing stocks for a period+site
apiRoutes.get('/stockDashboard/snapshot', (req, res) => {
  const { period, site } = req.query;
  if (!period) return res.status(400).json({ error: 'Missing required parameter: period' });

  const safeSite = (site || '').toString();
  const query = `
    SELECT category_id, opening_stock, closing_stock
    FROM tblStockDashboardSnapshot
    WHERE period = ? AND site = ?
  `;
  db.query(query, [period, safeSite], (err, results) => {
    if (err) {
      console.error('Error loading stock dashboard snapshot:', err);
      return res.status(500).json({ error: 'Failed to load snapshot' });
    }
    res.json(results || []);
  });
});

// Stock Dashboard Snapshot — save (upsert) opening/closing stocks for a period+site
apiRoutes.post('/stockDashboard/snapshot', (req, res) => {
  const { period, site, rows } = req.body;
  if (!period || !Array.isArray(rows) || rows.length === 0) {
    return res.status(400).json({ error: 'Missing required fields: period, rows' });
  }

  const safeSite = (site || '').toString();

  // Build multi-row upsert
  const values = rows.map(r => [
    period,
    safeSite,
    r.categoryId === null || r.categoryId === undefined ? -1 : Number(r.categoryId),
    Number(r.openingStock) || 0,
    Number(r.closingStock) || 0
  ]);

  const query = `
    INSERT INTO tblStockDashboardSnapshot (period, site, category_id, opening_stock, closing_stock)
    VALUES ?
    ON DUPLICATE KEY UPDATE
      opening_stock = VALUES(opening_stock),
      closing_stock = VALUES(closing_stock),
      last_modified = NOW()
  `;

  db.query(query, [values], (err) => {
    if (err) {
      console.error('Error saving stock dashboard snapshot:', err);
      return res.status(500).json({ error: 'Failed to save snapshot' });
    }
    res.json({ success: true });
  });
});

// Health check endpoint
const healthHandler = (req, res) => {
    const dbCheckStart = performance.now();

    db.query('SELECT 1', (err) => {
        const dbLatencyMs = Number((performance.now() - dbCheckStart).toFixed(2));
        const memoryUsage = process.memoryUsage();

        const payload = {
            status: err ? 'degraded' : 'ok',
            uptimeSeconds: Math.round(process.uptime()),
            eventLoopLagMs: Number(eventLoopLagMs.toFixed(2)),
            memoryMb: {
                rss: Number((memoryUsage.rss / (1024 * 1024)).toFixed(2)),
                heapUsed: Number((memoryUsage.heapUsed / (1024 * 1024)).toFixed(2)),
                heapTotal: Number((memoryUsage.heapTotal / (1024 * 1024)).toFixed(2))
            },
            database: {
                ready: !err && dbReady,
                latencyMs: dbLatencyMs,
                error: err ? `${err.code || 'DB_ERROR'}: ${err.sqlMessage || err.message}` : lastDbError
            }
        };

        res.status(err ? 503 : 200).json(payload);
    });
};

apiRoutes.get('/health', healthHandler);

// Start the server after all routes are defined
console.log('About to start listening on port', port);
try {
    const server = app.listen(port, '0.0.0.0', () => {
        console.log(`Server is running on port ${port}`);
    });
    console.log('Listen call completed');
} catch (err) {
    console.error('Fatal error starting server:', err);
    process.exit(1);
}

// Handle uncaught exceptions
process.on('uncaughtException', (err) => {
    console.error('Uncaught Exception:', err);
    process.exit(1);
});
