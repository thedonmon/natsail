import type { PublishOptions } from '@nats-io/nats-core'

import type {
  CoreSubscriptionBaseOptions,
  CoreSubscriptionOptions,
  NatsPayloadCodec,
} from './index.js'

const TEMPLATE_WHITESPACE_OR_CONTROL_RE = /[\s\p{Cc}\p{Cf}]/u
const PARAM_TOKEN_RE = /^\{([A-Za-z_][A-Za-z0-9_]*)\}$/
const INVALID_TOKEN_RE = /[.*>\s\p{Cc}\p{Cf}]/u

// Exported from this internal module so declaration emit can reference the symbol without exposing it from index.ts.
export const SUBJECT_WILDCARD: unique symbol = Symbol('@natsail/core/subject-wildcard')

/** Explicit NATS wildcard marker accepted only by `SubjectDefinition.subscribe()`. */
export interface SubjectWildcard<Token extends '*' | '>' = '*' | '>'> {
  readonly [SUBJECT_WILDCARD]: Token
}

/** Error codes reported by subject template compilation and parameter resolution. */
export type NatsSubjectTemplateErrorCode =
  | 'invalid-template'
  | 'duplicate-parameter'
  | 'missing-parameter'
  | 'invalid-token'
  | 'wildcard-publish'
  | 'invalid-wildcard'

/** Typed error thrown when a subject template or parameter value violates NATS subject rules. */
export class NatsSubjectTemplateError extends Error {
  readonly name = 'NatsSubjectTemplateError'

  constructor(
    readonly code: NatsSubjectTemplateErrorCode,
    message: string
  ) {
    super(message)
  }
}

// Tail-recursive with accumulators so long templates stay under TypeScript's recursion limit.
type SubjectTokens<
  Template extends string,
  Tokens extends string[] = [],
> = Template extends `${infer Head}.${infer Rest}`
  ? SubjectTokens<Rest, [...Tokens, Head]>
  : [...Tokens, Template]

type SubjectParamList<
  Template extends string,
  Params extends string[] = [],
> = Template extends `${string}{${infer Param}}${infer Rest}`
  ? SubjectParamList<Rest, [...Params, Param]>
  : Params

type SubjectParamNames<Template extends string> = SubjectParamList<Template>[number]

type IsPartialParamToken<Token extends string> = Token extends `${string}${'{' | '}'}${string}`
  ? Token extends `{${infer Name}}`
    ? Name extends '' | `${string}${'{' | '}'}${string}`
      ? true
      : false
    : true
  : false

// Token checks walk the tuple one element at a time: indexing with [number] would collapse to
// `string` as soon as one interpolated segment is `string`, hiding the literal tokens.
type HasPartialParamToken<Tokens extends string[]> = Tokens extends [
  infer Head extends string,
  ...infer Rest extends string[],
]
  ? IsPartialParamToken<Head> extends true
    ? true
    : HasPartialParamToken<Rest>
  : false

type HasWildcardToken<Tokens extends string[]> = Tokens extends [
  infer Head extends string,
  ...infer Rest extends string[],
]
  ? Head extends '*' | '>'
    ? true
    : HasWildcardToken<Rest>
  : false

type HasDuplicate<Names extends readonly string[]> = Names extends [
  infer Head,
  ...infer Rest extends string[],
]
  ? Head extends Rest[number]
    ? true
    : HasDuplicate<Rest>
  : false

type HasLiteralWildcard<Template extends string> = HasWildcardToken<SubjectTokens<Template>>

interface SubjectTemplateTypeError<Message extends string> {
  readonly 'NATS subject template error': Message
}

/**
 * Compile-time template check for `defineSubject`. A plain `string` template cannot infer its
 * parameters, so it must be a string literal or template literal type. Each check is written as
 * `true extends ...` because a union template distributes to `boolean` when any member fails.
 */
type SubjectTemplateCheck<Template extends string> = string extends Template
  ? SubjectTemplateTypeError<'template must be a string literal type'>
  : true extends HasPartialParamToken<SubjectTokens<Template>>
    ? SubjectTemplateTypeError<'parameters must be whole {name} tokens'>
    : true extends HasDuplicate<SubjectParamList<Template>>
      ? SubjectTemplateTypeError<'parameter names must be unique'>
      : unknown

/**
 * Concrete parameter map inferred from a subject template's `{param}` tokens. Templates with a
 * literal `*` or `>` token have no concrete subject, so their parameter type is `never`.
 */
export type SubjectParams<Template extends string> =
  true extends HasLiteralWildcard<Template>
    ? never
    : [SubjectParamNames<Template>] extends [never]
      ? Record<string, never>
      : { readonly [K in SubjectParamNames<Template>]: string }

/** Subscription parameter map inferred from a template, permitting explicit `wildcard()` markers. */
export type SubjectSubscribeParams<Template extends string> = [
  SubjectParamNames<Template>,
] extends [never]
  ? Record<string, never>
  : {
      readonly [K in SubjectParamNames<Template>]: Template extends `${string}.{${K}}` | `{${K}}`
        ? string | SubjectWildcard<'*'> | SubjectWildcard<'>'>
        : string | SubjectWildcard<'*'>
    }

/** Compiled subject template binding a validated NATS subject pattern to a payload codec. */
export interface SubjectDefinition<Template extends string, T> {
  readonly template: Template
  readonly codec: NatsPayloadCodec<T>
  /** Resolves a concrete NATS subject string and rejects wildcards. */
  subject(params: SubjectParams<Template>): string
  /** Encodes `value` and returns spreadable arguments for `runtime.publish(...)`. */
  publish(
    params: SubjectParams<Template>,
    value: T,
    options?: PublishOptions
  ): [subject: string, data: Uint8Array, options?: PublishOptions]
  /** Resolves a subscription subject (allowing explicit `wildcard()` markers) and attaches `codec`. */
  subscribe(
    params: SubjectSubscribeParams<Template>,
    options?: Omit<CoreSubscriptionBaseOptions, 'subject'>
  ): CoreSubscriptionOptions<T>
}

type ParsedToken =
  | { readonly kind: 'literal'; readonly value: string }
  | { readonly kind: 'param'; readonly name: string }

interface ParsedTemplate {
  readonly tokens: readonly ParsedToken[]
  readonly hasParams: boolean
  readonly hasLiteralWildcard: boolean
}

function isSubjectWildcard(value: unknown): value is SubjectWildcard {
  return typeof value === 'object' && value !== null && Object.hasOwn(value, SUBJECT_WILDCARD)
}

function parseToken(
  token: string,
  index: number,
  total: number,
  seenParams: Set<string>
): { readonly parsed: ParsedToken; readonly isWildcard: boolean } {
  if (token.length === 0) {
    throw new NatsSubjectTemplateError(
      'invalid-template',
      'NATS subject template must not contain empty tokens'
    )
  }
  if (token.includes('{') || token.includes('}')) {
    const match = PARAM_TOKEN_RE.exec(token)
    if (!match) {
      throw new NatsSubjectTemplateError(
        'invalid-template',
        `NATS subject template token "${token}" has an invalid parameter syntax`
      )
    }
    const name = match[1]!
    if (seenParams.has(name)) {
      throw new NatsSubjectTemplateError(
        'duplicate-parameter',
        `NATS subject template contains duplicate parameter "${name}"`
      )
    }
    seenParams.add(name)
    return { parsed: { kind: 'param', name }, isWildcard: false }
  }
  if (token === '*') {
    return { parsed: { kind: 'literal', value: '*' }, isWildcard: true }
  }
  if (token === '>') {
    if (index !== total - 1) {
      throw new NatsSubjectTemplateError(
        'invalid-template',
        'NATS subject template wildcard ">" is only valid as the final token'
      )
    }
    return { parsed: { kind: 'literal', value: '>' }, isWildcard: true }
  }
  if (token.includes('*') || token.includes('>')) {
    throw new NatsSubjectTemplateError(
      'invalid-template',
      `NATS subject template token "${token}" contains an invalid partial wildcard`
    )
  }
  return { parsed: { kind: 'literal', value: token }, isWildcard: false }
}

function parseTemplate(template: unknown): ParsedTemplate {
  if (typeof template !== 'string' || template.length === 0) {
    throw new NatsSubjectTemplateError(
      'invalid-template',
      'NATS subject template must be a non-empty string'
    )
  }
  if (TEMPLATE_WHITESPACE_OR_CONTROL_RE.test(template)) {
    throw new NatsSubjectTemplateError(
      'invalid-template',
      'NATS subject template must not contain whitespace or control characters'
    )
  }
  const rawTokens = template.split('.')
  const seenParams = new Set<string>()
  const tokens: ParsedToken[] = []
  let hasLiteralWildcard = false
  for (let i = 0; i < rawTokens.length; i += 1) {
    const { parsed, isWildcard } = parseToken(rawTokens[i]!, i, rawTokens.length, seenParams)
    if (isWildcard) hasLiteralWildcard = true
    tokens.push(parsed)
  }
  return { tokens, hasParams: seenParams.size > 0, hasLiteralWildcard }
}

function resolveParamToken(
  value: unknown,
  name: string,
  isLast: boolean,
  allowWildcards: boolean
): string {
  if (value === undefined) {
    throw new NatsSubjectTemplateError(
      'missing-parameter',
      `Missing NATS subject template parameter "${name}"`
    )
  }
  if (isSubjectWildcard(value)) {
    if (!allowWildcards) {
      throw new NatsSubjectTemplateError(
        'wildcard-publish',
        `Cannot use a wildcard marker for parameter "${name}" when publishing or building a concrete subject`
      )
    }
    const token = value[SUBJECT_WILDCARD]
    if (token !== '*' && token !== '>') {
      throw new NatsSubjectTemplateError(
        'invalid-wildcard',
        `NATS subject wildcard must be '*' or '>'`
      )
    }
    if (token === '>' && !isLast) {
      throw new NatsSubjectTemplateError(
        'invalid-wildcard',
        `NATS subject wildcard ">" is only valid for the final parameter "${name}"`
      )
    }
    return token
  }
  if (typeof value !== 'string' || value.length === 0 || INVALID_TOKEN_RE.test(value)) {
    throw new NatsSubjectTemplateError(
      'invalid-token',
      `Invalid value for NATS subject template parameter "${name}"`
    )
  }
  return value
}

function resolveSubject(parsed: ParsedTemplate, params: unknown, allowWildcards: boolean): string {
  if (!allowWildcards && parsed.hasLiteralWildcard) {
    throw new NatsSubjectTemplateError(
      'wildcard-publish',
      'Cannot publish to or build a concrete subject from a template with literal wildcards'
    )
  }
  if (parsed.hasParams && (params === null || params === undefined || typeof params !== 'object')) {
    throw new NatsSubjectTemplateError(
      'missing-parameter',
      'Missing parameters object for NATS subject template'
    )
  }
  const paramRecord = params as Record<string, unknown> | undefined
  const parts: string[] = []
  const lastIndex = parsed.tokens.length - 1
  for (let i = 0; i < parsed.tokens.length; i += 1) {
    const token = parsed.tokens[i]!
    if (token.kind === 'literal') {
      parts.push(token.value)
    } else {
      const value =
        paramRecord !== undefined && Object.hasOwn(paramRecord, token.name)
          ? paramRecord[token.name]
          : undefined
      parts.push(resolveParamToken(value, token.name, i === lastIndex, allowWildcards))
    }
  }
  return parts.join('.')
}

/** Creates an explicit NATS wildcard marker (`'*'` or `'>'`) for `SubjectDefinition.subscribe()`. */
export function wildcard<Token extends '*' | '>' = '*'>(
  token: Token = '*' as Token
): SubjectWildcard<Token> {
  if (token !== '*' && token !== '>') {
    throw new NatsSubjectTemplateError(
      'invalid-wildcard',
      `NATS subject wildcard must be '*' or '>'`
    )
  }
  return Object.freeze({ [SUBJECT_WILDCARD]: token })
}

/**
 * Validates a subject template and binds it to a payload codec. The template must have a literal
 * type; duplicate and partial-token parameters are rejected at compile time and at runtime.
 */
export function defineSubject<const Template extends string, T>(
  template: Template & SubjectTemplateCheck<Template>,
  codec: NatsPayloadCodec<T>
): SubjectDefinition<Template, T> {
  const parsed = parseTemplate(template)
  if (
    codec === null ||
    typeof codec !== 'object' ||
    typeof codec.encode !== 'function' ||
    typeof codec.decode !== 'function'
  ) {
    throw new TypeError('NATS subject definition requires a codec with encode and decode functions')
  }

  const definition: SubjectDefinition<Template, T> = {
    template,
    codec,
    subject(params) {
      return resolveSubject(parsed, params, false)
    },
    publish(params, value, options) {
      const resolved = resolveSubject(parsed, params, false)
      const data = codec.encode(value)
      return options === undefined ? [resolved, data] : [resolved, data, options]
    },
    subscribe(params, options) {
      const resolved = resolveSubject(parsed, params, true)
      return options === undefined
        ? { subject: resolved, codec }
        : { ...options, subject: resolved, codec }
    },
  }
  return Object.freeze(definition)
}
