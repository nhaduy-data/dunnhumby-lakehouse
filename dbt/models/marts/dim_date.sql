-- Ngay 1..711 kem week_no va ngay bat dau tuan theo quy uoc (tuan 1 = 2024-01-01).
-- Quy tac dunnhumby: tuan 1 gom ngay 1..5, tu tuan 2 tro di moi tuan 7 ngay -> week_no = floor((day + 1) / 7) + 1.
with days as (
    select day
    from unnest(sequence(1, 711)) as t(day)
)
select
    day,
    cast(floor((day + 1) / 7.0) as integer) + 1                                     as week_no,
    date_add('day', cast(floor((day + 1) / 7.0) as integer) * 7, date '2024-01-01') as week_start_date
from days
