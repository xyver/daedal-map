/**
 * One time contract for the app, the same rules as import_kit/time.py.
 *
 * Times travel as UTC epoch milliseconds at the start of a period, with a
 * declared precision: year, month, week (ISO, Monday start), day, or instant.
 * Years are historical (no year 0; -500 is 500 BCE); date arithmetic uses
 * astronomical years on the proleptic Gregorian calendar. Years are computed
 * with explicit day arithmetic, never Date.UTC, which maps years 0-99 into
 * the 1900s. Both modules run the cases in import_kit/time_cases.json.
 */

export const PRECISIONS = ['year', 'month', 'week', 'day', 'instant'];
export const MS_PER_DAY = 86400000;
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
const floorDiv = (a, b) => Math.floor(a / b);
const mod = (a, b) => ((a % b) + b) % b;

export function toAstronomical(year) {
  if (year === 0) throw new Error('year 0 does not exist in historical numbering');
  return year < 0 ? year + 1 : year;
}

export function toHistorical(year) {
  return year <= 0 ? year - 1 : year;
}

export function daysFromCivil(year, month, day) {
  const y = year - (month <= 2 ? 1 : 0);
  const era = floorDiv(y, 400);
  const yearOfEra = y - era * 400;
  const dayOfYear = floorDiv(153 * (month + (month > 2 ? -3 : 9)) + 2, 5) + day - 1;
  const dayOfEra = yearOfEra * 365 + floorDiv(yearOfEra, 4) - floorDiv(yearOfEra, 100) + dayOfYear;
  return era * 146097 + dayOfEra - 719468;
}

export function civilFromDays(days) {
  const z = days + 719468;
  const era = floorDiv(z, 146097);
  const dayOfEra = z - era * 146097;
  const yearOfEra = floorDiv(dayOfEra - floorDiv(dayOfEra, 1460) + floorDiv(dayOfEra, 36524) - floorDiv(dayOfEra, 146096), 365);
  const dayOfYear = dayOfEra - (365 * yearOfEra + floorDiv(yearOfEra, 4) - floorDiv(yearOfEra, 100));
  const monthIndex = floorDiv(5 * dayOfYear + 2, 153);
  const day = dayOfYear - floorDiv(153 * monthIndex + 2, 5) + 1;
  const month = monthIndex + (monthIndex < 10 ? 3 : -9);
  return [yearOfEra + era * 400 + (month <= 2 ? 1 : 0), month, day];
}

function daysInMonth(year, month) {
  return month === 12 ? 31 : daysFromCivil(year, month + 1, 1) - daysFromCivil(year, month, 1);
}

export function isoWeekStartDays(weekYear, week) {
  const jan4 = daysFromCivil(weekYear, 1, 4);
  return jan4 - mod(jan4 + 3, 7) + (week - 1) * 7;
}

function isoWeeksInYear(weekYear) {
  return (isoWeekStartDays(weekYear + 1, 1) - isoWeekStartDays(weekYear, 1)) / 7;
}

export function isoWeekOfDays(days) {
  const year = civilFromDays(days)[0];
  for (const weekYear of [year + 1, year, year - 1]) {
    const start = isoWeekStartDays(weekYear, 1);
    if (days >= start) return [weekYear, floorDiv(days - start, 7) + 1];
  }
  throw new Error('unreachable');
}

const YEAR = /^\s*([+-]?\d{1,6})\s*$/;
const MONTH = /^\s*([+-]?\d{1,6})-(\d{1,2})\s*$/;
const WEEK = /^\s*([+-]?\d{1,6})-W(\d{1,2})\s*$/i;
const DAY = /^\s*([+-]?\d{1,6})-(\d{1,2})-(\d{1,2})\s*$/;
const INSTANT = /^\s*([+-]?\d{1,6})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,6}))?)?\s*(Z|[+-]\d{2}:?\d{2})?\s*$/i;

function checkMonth(month, value) {
  if (month < 1 || month > 12) throw new Error(`month ${month} does not exist: ${value}`);
}

/** Return [epochMs, precision] for the start of the period value names. */
export function parse(value, precision) {
  if (!PRECISIONS.includes(precision)) throw new Error(`unknown precision ${precision}`);
  if (typeof value === 'boolean') throw new Error('a boolean is not a time');
  if (precision === 'instant' && typeof value === 'number') return [Math.trunc(value), precision];
  if (precision === 'year' && typeof value === 'number') {
    return [daysFromCivil(toAstronomical(value), 1, 1) * MS_PER_DAY, precision];
  }
  const text = String(value);
  let m;
  if (precision === 'year') {
    if (!(m = YEAR.exec(text))) throw new Error(`not a year: ${value}`);
    return [daysFromCivil(toAstronomical(Number(m[1])), 1, 1) * MS_PER_DAY, precision];
  }
  if (precision === 'month') {
    if (!(m = MONTH.exec(text) || DAY.exec(text))) throw new Error(`not a month: ${value}`);
    checkMonth(Number(m[2]), value);
    return [daysFromCivil(toAstronomical(Number(m[1])), Number(m[2]), 1) * MS_PER_DAY, precision];
  }
  if (precision === 'week') {
    if (!(m = WEEK.exec(text))) throw new Error(`not an ISO week: ${value}`);
    const year = toAstronomical(Number(m[1]));
    const week = Number(m[2]);
    if (week < 1 || week > isoWeeksInYear(year)) throw new Error(`week ${week} does not exist in ${m[1]}`);
    return [isoWeekStartDays(year, week) * MS_PER_DAY, precision];
  }
  if (precision === 'day') {
    if (!(m = DAY.exec(text))) throw new Error(`not a day: ${value}`);
    const year = toAstronomical(Number(m[1]));
    const month = Number(m[2]);
    const day = Number(m[3]);
    checkMonth(month, value);
    if (day < 1 || day > daysInMonth(year, month)) throw new Error(`day ${day} does not exist: ${value}`);
    return [daysFromCivil(year, month, day) * MS_PER_DAY, precision];
  }
  if (!(m = INSTANT.exec(text))) throw new Error(`not an ISO 8601 instant: ${value}`);
  checkMonth(Number(m[2]), value);
  let ms = daysFromCivil(toAstronomical(Number(m[1])), Number(m[2]), Number(m[3])) * MS_PER_DAY
    + (Number(m[4]) * 3600 + Number(m[5]) * 60 + Number(m[6] || 0)) * 1000
    + Math.floor(Number((m[7] || '0').padEnd(6, '0')) / 1000);
  const zone = (m[8] || 'Z').toUpperCase();
  if (zone !== 'Z') {
    const sign = zone[0] === '+' ? 1 : -1;
    const digits = zone.slice(1).replace(':', '');
    ms -= sign * (Number(digits.slice(0, 2)) * 60 + Number(digits.slice(2))) * 60000;
  }
  return [ms, precision];
}

/** First and last epoch ms of a historical year: { start, end }. */
export function yearRangeMs(year) {
  const start = parse(year, 'year')[0];
  return { start, end: parse(year === -1 ? 1 : year + 1, 'year')[0] - 1 };
}

export function periodStart(epochMs, precision) {
  const days = floorDiv(epochMs, MS_PER_DAY);
  if (precision === 'instant') return epochMs;
  if (precision === 'day') return days * MS_PER_DAY;
  if (precision === 'week') return (days - mod(days + 3, 7)) * MS_PER_DAY;
  const [year, month] = civilFromDays(days);
  if (precision === 'month') return daysFromCivil(year, month, 1) * MS_PER_DAY;
  if (precision === 'year') return daysFromCivil(year, 1, 1) * MS_PER_DAY;
  throw new Error(`unknown precision ${precision}`);
}

/** The historical year a time belongs to: the ISO week-year for weeks. */
export function periodYear(epochMs, precision) {
  const days = floorDiv(epochMs, MS_PER_DAY);
  if (precision === 'week') return toHistorical(isoWeekOfDays(days)[0]);
  if (!PRECISIONS.includes(precision)) throw new Error(`unknown precision ${precision}`);
  return toHistorical(civilFromDays(days)[0]);
}

export function yearLabel(historicalYear) {
  return historicalYear < 0 ? `${-historicalYear} BCE` : String(historicalYear);
}

/** Label a time at its declared precision, never finer. */
export function format(epochMs, precision) {
  const days = floorDiv(epochMs, MS_PER_DAY);
  const [year, month, day] = civilFromDays(days);
  const labelYear = yearLabel(toHistorical(year));
  if (precision === 'year') return labelYear;
  if (precision === 'month') return `${MONTHS[month - 1]} ${labelYear}`;
  if (precision === 'week') {
    const [weekYear, week] = isoWeekOfDays(days);
    return `Week ${week}, ${yearLabel(toHistorical(weekYear))}`;
  }
  if (precision === 'day') return `${MONTHS[month - 1]} ${day}, ${labelYear}`;
  if (precision === 'instant') {
    const msOfDay = epochMs - days * MS_PER_DAY;
    const pad = (n) => String(n).padStart(2, '0');
    const hours = floorDiv(msOfDay, 3600000);
    const minutes = floorDiv(msOfDay % 3600000, 60000);
    const seconds = floorDiv(msOfDay % 60000, 1000);
    return `${MONTHS[month - 1]} ${day}, ${labelYear} ${pad(hours)}:${pad(minutes)}:${pad(seconds)} UTC`;
  }
  throw new Error(`unknown precision ${precision}`);
}

/** Read an animation instant in UTC. Null and malformed frames never become epoch zero. */
export function animationTime(value) {
  if (typeof value === 'number') return Number.isSafeInteger(value) ? value : NaN;
  if (value instanceof Date) return value.getTime();
  if (typeof value !== 'string') return NaN;
  const text = value.trim();
  try {
    if (DAY.test(text)) return parse(text, 'day')[0];
    const match = INSTANT.exec(text);
    if (!match || +match[4] > 23 || +match[5] > 59 || +(match[6] || 0) > 59) return NaN;
    if (match[8] && match[8].toUpperCase() !== 'Z') {
      const offset = match[8].slice(1).replace(':', '');
      if (+offset.slice(0, 2) > 23 || +offset.slice(2) > 59) return NaN;
    }
    parse(text.split(/[T ]/i)[0], 'day');
    return parse(text, 'instant')[0];
  } catch {
    return NaN;
  }
}
