const WITH_OFFSET =
  /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:\d{2})$/;

/**
 * Parse an event time. An explicit UTC offset is required: without one the
 * server's own time zone would silently shift the event.
 */
export function parseEventTime(value: string, field: string): Date {
  const v = value.trim();
  if (!WITH_OFFSET.test(v)) {
    throw new Error(
      `${field} must be ISO 8601 with a time zone offset, e.g. 2026-12-12T09:00:00+00:00 (got "${value}")`,
    );
  }
  const date = new Date(v);
  if (Number.isNaN(date.getTime())) {
    throw new Error(`${field} is not a valid date: "${value}"`);
  }
  return date;
}
