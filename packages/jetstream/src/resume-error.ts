/** Why a saved checkpoint cannot be resumed. */
export type JetStreamResumeErrorCode =
  | 'checkpoint-stream-mismatch'
  | 'checkpoint-epoch-mismatch'
  | 'checkpoint-scope-mismatch'
  | 'retention-gap'

export interface JetStreamResumeErrorDetails {
  checkpointSequence?: number
  firstAvailableSequence?: number
}

export class JetStreamResumeError extends Error {
  readonly name = 'JetStreamResumeError'
  readonly checkpointSequence?: number
  readonly firstAvailableSequence?: number

  constructor(
    readonly code: JetStreamResumeErrorCode,
    message: string,
    details: JetStreamResumeErrorDetails = {}
  ) {
    super(message)
    if (details.checkpointSequence !== undefined) {
      this.checkpointSequence = details.checkpointSequence
    }
    if (details.firstAvailableSequence !== undefined) {
      this.firstAvailableSequence = details.firstAvailableSequence
    }
  }
}
