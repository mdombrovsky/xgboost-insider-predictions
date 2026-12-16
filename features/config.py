"""Configuration shared by feature dataset producers and consumers."""

# The windows over which we calculate lookback features
LOOKBACK_DAYS = [7, 30, 90, 365, 730]

# The periods over which we calculate forward-looking targets
LOOKFORWARD_DAYS = [30, 90, 365]

# The threshold of what counts as a repeated purchase for a buyer, in terms of distinct days
BUYER_REPEAT_MIN_PURCHASE_DAYS = 2

# The maximum number of days to look back for a buyer's prior purchase history (other than prior history lookback)
BUYER_PRIOR_HISTORY_DAYS = 365

# For calculating the portion of what buyers purchases have been repeated in prior years
BUYER_ROUTINE_HISTORY_YEARS = 3

# Maximum calendar days of SEC history for transaction-date and buyer features.
# Budget up to 366 days per comparison year and 30 more to reach the first of the month.
MAX_DATA_LOOKBACK_DAYS = max(LOOKBACK_DAYS) + max(BUYER_PRIOR_HISTORY_DAYS, 366 * BUYER_ROUTINE_HISTORY_YEARS + 30)

# Hard limit on calendar days of source data after the last observation in a query.
MAX_DATA_LOOKFORWARD_DAYS = max(LOOKFORWARD_DAYS)
