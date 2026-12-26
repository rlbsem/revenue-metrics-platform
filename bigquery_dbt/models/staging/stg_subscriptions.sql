select *, case when contract_type = 'recurring' and is_trial = 0
  then {{ annualized_cents('fee_cents', 'billing_months') }} else 0 end as annual_cents
from {{ source('raw','subscription_contracts') }}
