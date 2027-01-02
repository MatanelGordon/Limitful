// The Redis url holds a password: it must never reach an error, an event, a log line or `status`.

const CREDENTIALS = /(rediss?:\/\/)[^@\s/]*@/gi;

/** The url with its password replaced by `***`; a value that is not a url is not echoed at all. */
export function redactUrl(url: string): string {
  try {
    const parsed = new URL(url);
    if (parsed.password === '') return url;
    parsed.password = '***';
    return parsed.toString().replace(/\/$/, url.endsWith('/') ? '/' : '');
  } catch {
    return '<invalid url>';
  }
}

/** Text with this url's password, the url itself and any `scheme://user:pass@` removed. */
export function redactMessage(text: string, url: string): string {
  let clean = text;
  try {
    const parsed = new URL(url);
    const secrets = new Set([parsed.password, safeDecode(parsed.password)]);
    for (const secret of secrets) if (secret !== '') clean = clean.replaceAll(secret, '***');
  } catch {
    // Not a url: nothing to pick out beyond the generic pattern below.
  }
  clean = clean.replaceAll(url, redactUrl(url));
  return clean.replace(CREDENTIALS, '$1***@');
}

function safeDecode(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}
