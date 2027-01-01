# Architecture

## Order state machine

<!-- transitions -->
| From | To | Cause |
|---|---|---|
| PendingNew | New | venue confirms the order |
| PendingNew | PartiallyFilled | fill or confirmation after a partial fill |
| PendingNew | Filled | fills complete the order before the acknowledgement |
| PendingNew | Canceled | venue reports a cancel |
| PendingNew | Rejected | venue refuses, or the request was never sent |
| PendingNew | Expired | IOC/FOK remainder or venue expiry |
| PendingNew | Unknown | timeout, or restart before the answer was recorded |
| New | PartiallyFilled | fill |
| New | PendingCancel | cancel is about to be sent |
| New | Filled | fill completes the order |
| New | Canceled | venue reports a cancel |
| New | Rejected | venue refuses after a first acknowledgement |
| New | Expired | venue expiry |
| New | Unknown | venue no longer knows a confirmed order |
| PartiallyFilled | PendingCancel | cancel is about to be sent |
| PartiallyFilled | Filled | fill completes the order |
| PartiallyFilled | Canceled | venue reports a cancel |
| PartiallyFilled | Expired | IOC remainder or venue expiry |
| PartiallyFilled | Unknown | venue no longer knows a confirmed order |
| PendingCancel | New | cancel had no effect, nothing filled |
| PendingCancel | PartiallyFilled | cancel had no effect, partly filled |
| PendingCancel | Filled | fill wins the race against the cancel |
| PendingCancel | Canceled | venue confirms the cancel |
| PendingCancel | Expired | venue expiry |
| PendingCancel | Unknown | cancel timed out, or venue lost the order |
| Canceled | Filled | late fill completes the order |
| Expired | Filled | late fill completes the order |
| Unknown | New | query finds the order live |
| Unknown | PartiallyFilled | fill, or query finds it partly filled |
| Unknown | Filled | fills complete the order |
| Unknown | Canceled | query finds it canceled |
| Unknown | Rejected | refused, or proven never accepted |
| Unknown | Expired | query finds it expired |
| Rejected | New | venue contradicts itself; kill switch trips |
| Rejected | PartiallyFilled | venue contradicts itself; kill switch trips |
| Rejected | Filled | venue contradicts itself; kill switch trips |
