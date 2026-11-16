# Password reset link expired

Category: access

## Symptoms

User clicks a password reset link and receives an expired token notice.

## Resolution steps

1. Verify the account email address matches the registered profile.
2. Issue a single-use reset link valid for 15 minutes.
3. Ask the user to check spam filters if two reset requests arrive out of order.
4. Reply with confirmation once the new token is issued.
