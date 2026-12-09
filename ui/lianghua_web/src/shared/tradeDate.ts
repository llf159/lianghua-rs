export const DEFAULT_DATE_OPTION = ''

export function normalizeTradeDates(values: string[]) {
  const unique = new Set<string>()
  values.forEach((value) => {
    const next = value.trim()
    if (next !== '') {
      unique.add(next)
    }
  })
  return [...unique].sort((left, right) => right.localeCompare(left))
}

export function pickDateValue(currentValue: string, options: string[]) {
  if (options.length === 0) {
    return DEFAULT_DATE_OPTION
  }
  return options.includes(currentValue) ? currentValue : options[0]
}

export function normalizeDateValue(value: unknown) {
  if (typeof value !== 'string' && typeof value !== 'number') {
    return ''
  }

  const text = String(value).trim()
  if (text === '') {
    return ''
  }

  const isoMatch = text.match(/^(\d{4}-\d{2}-\d{2})/)
  if (isoMatch?.[1]) {
    return isoMatch[1]
  }

  const compactMatch = text.match(/^(\d{8})/)
  if (compactMatch?.[1]) {
    return compactMatch[1]
  }

  const digits = text.replace(/\D/g, '')
  if (digits.length >= 8) {
    return digits.slice(0, 8)
  }

  return text
}

export function formatTradeDate(value: string | null | undefined) {
  if (!value) {
    return '--'
  }

  if (/^\d{8}$/.test(value)) {
    return `${value.slice(0, 4)}-${value.slice(4, 6)}-${value.slice(6, 8)}`
  }

  return value
}

export function inputDateToCompact(value: string) {
  return value.replaceAll('-', '').trim()
}
