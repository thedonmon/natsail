/** Errors that package recovery stops on instead of retrying. */
export const applicationDeliveryFailures = new WeakSet<object>()

/** @internal Makes package recovery stop on `error` instead of retrying it. */
export function terminalRecoveryError<E extends object>(error: E): E {
  applicationDeliveryFailures.add(error)
  return error
}
