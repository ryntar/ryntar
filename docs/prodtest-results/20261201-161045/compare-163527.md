# Сравнение с эталоном

Сервер: `http://localhost:30920` (client=raw), 2026-12-01T16:35:27+06:00

**Совпало: 67 из 498 (13.5%)**. Суммарное время: эталон 4377 мс, текущий 39098 мс.

## Расхождения

### hedis_filter_BCS_2024

Файл: `queries/001_hedis_filter_BCS_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0007766","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0011","denominator":102,"doc_id":"hs24-0007766","measure_code":"BCS","numerator":102,"pcp_id":"PCP00700","rate":1},"sort":[1.0,"hs24-0007766"]},{"_id":"hs24-0008579","_index":"h…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_BCS_2024

Файл: `queries/002_hedis_terms_BCS_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0047802","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denominator":198,"doc_id":"hs24-0047802","numerator":198,"rate":1},"sort":[198,"hs24-0047802"]},{"_id":"hs24-0094876","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denom…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_CCS_2025

Файл: `queries/003_hedis_filter_CCS_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0101036","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0141","denominator":133,"doc_id":"hs25-0101036","measure_code":"CCS","numerator":41,"pcp_id":"PCP02654","rate":0.31},"sort":[0.31,"hs25-0101036"]},{"_id":"hs25-0104327","_index"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_CCS_2025

Файл: `queries/004_hedis_terms_CCS_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0034719","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"denominator":197,"doc_id":"hs25-0034719","numerator":187,"rate":0.95},"sort":[187,"hs25-0034719"]},{"_id":"hs25-0017320","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_COL_2024

Файл: `queries/005_hedis_filter_COL_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0247817","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0001","denominator":156,"doc_id":"hs24-0247817","measure_code":"COL","numerator":156,"pcp_id":"PCP00809","rate":1},"sort":[1.0,"hs24-0247817"]},{"_id":"hs24-0250295","_index":"h…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_COL_2024

Файл: `queries/006_hedis_terms_COL_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0227943","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denominator":180,"doc_id":"hs24-0227943","numerator":180,"rate":1},"sort":[180,"hs24-0227943"]},{"_id":"hs24-0233293","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denom…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_CDC_2025

Файл: `queries/007_hedis_filter_CDC_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0078589","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0001","denominator":63,"doc_id":"hs25-0078589","measure_code":"CDC","numerator":47,"pcp_id":"PCP04132","rate":0.75},"sort":[0.75,"hs25-0078589"]},{"_id":"hs25-0083393","_index":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_CDC_2025

Файл: `queries/008_hedis_terms_CDC_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0031282","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"denominator":180,"doc_id":"hs25-0031282","numerator":174,"rate":0.97},"sort":[174,"hs25-0031282"]},{"_id":"hs25-0014900","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_CBP_2024

Файл: `queries/009_hedis_filter_CBP_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0003204","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0040","denominator":13,"doc_id":"hs24-0003204","measure_code":"CBP","numerator":13,"pcp_id":"PCP04573","rate":1},"sort":[1.0,"hs24-0003204"]},{"_id":"hs24-0004061","_index":"hed…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_CBP_2024

Файл: `queries/010_hedis_terms_CBP_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0257113","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denominator":189,"doc_id":"hs24-0257113","numerator":182,"rate":0.96},"sort":[182,"hs24-0257113"]},{"_id":"hs24-0001115","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_AMM_2025

Файл: `queries/011_hedis_filter_AMM_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0083807","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0052","denominator":193,"doc_id":"hs25-0083807","measure_code":"AMM","numerator":38,"pcp_id":"PCP01838","rate":0.2},"sort":[0.2,"hs25-0083807"]},{"_id":"hs25-0087335","_index":"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_AMM_2025

Файл: `queries/012_hedis_terms_AMM_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0226790","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"denominator":180,"doc_id":"hs25-0226790","numerator":171,"rate":0.95},"sort":[171,"hs25-0226790"]},{"_id":"hs25-0277559","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_ADD_2024

Файл: `queries/013_hedis_filter_ADD_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0223302","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0012","denominator":85,"doc_id":"hs24-0223302","measure_code":"ADD","numerator":85,"pcp_id":"PCP03497","rate":1},"sort":[1.0,"hs24-0223302"]},{"_id":"hs24-0234274","_index":"hed…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_ADD_2024

Файл: `queries/014_hedis_terms_ADD_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0184754","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denominator":169,"doc_id":"hs24-0184754","numerator":164,"rate":0.97},"sort":[164,"hs24-0184754"]},{"_id":"hs24-0081701","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_W30_2025

Файл: `queries/015_hedis_filter_W30_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0228868","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0144","denominator":103,"doc_id":"hs25-0228868","measure_code":"W30","numerator":68,"pcp_id":"PCP00133","rate":0.66},"sort":[0.66,"hs25-0228868"]},{"_id":"hs25-0261515","_index"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_W30_2025

Файл: `queries/016_hedis_terms_W30_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0360068","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"denominator":190,"doc_id":"hs25-0360068","numerator":172,"rate":0.91},"sort":[172,"hs25-0360068"]},{"_id":"hs25-0372661","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_WCV_2024

Файл: `queries/017_hedis_filter_WCV_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0003396","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0184","denominator":33,"doc_id":"hs24-0003396","measure_code":"WCV","numerator":33,"pcp_id":"PCP04178","rate":1},"sort":[1.0,"hs24-0003396"]},{"_id":"hs24-0006136","_index":"hed…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_WCV_2024

Файл: `queries/018_hedis_terms_WCV_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0279395","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denominator":179,"doc_id":"hs24-0279395","numerator":164,"rate":0.92},"sort":[164,"hs24-0279395"]},{"_id":"hs24-0065316","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_IMA_2025

Файл: `queries/019_hedis_filter_IMA_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0146716","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","denominator":59,"doc_id":"hs25-0146716","measure_code":"IMA","numerator":36,"pcp_id":"PCP00227","rate":0.61},"sort":[0.61,"hs25-0146716"]},{"_id":"hs25-0150792","_index":"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_IMA_2025

Файл: `queries/020_hedis_terms_IMA_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0121964","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"denominator":184,"doc_id":"hs25-0121964","numerator":166,"rate":0.9},"sort":[166,"hs25-0121964"]},{"_id":"hs25-0286298","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"den…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_CIS_2024

Файл: `queries/021_hedis_filter_CIS_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0214663","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0006","denominator":3,"doc_id":"hs24-0214663","measure_code":"CIS","numerator":3,"pcp_id":"PCP03711","rate":1},"sort":[1.0,"hs24-0214663"]},{"_id":"hs24-0220093","_index":"hedis…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_CIS_2024

Файл: `queries/022_hedis_terms_CIS_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0203825","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denominator":195,"doc_id":"hs24-0203825","numerator":160,"rate":0.82},"sort":[160,"hs24-0203825"]},{"_id":"hs24-0261460","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_SPC_2025

Файл: `queries/023_hedis_filter_SPC_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0026804","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0010","denominator":134,"doc_id":"hs25-0026804","measure_code":"SPC","numerator":77,"pcp_id":"PCP04899","rate":0.57},"sort":[0.57,"hs25-0026804"]},{"_id":"hs25-0081518","_index"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_SPC_2025

Файл: `queries/024_hedis_terms_SPC_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0388305","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"denominator":196,"doc_id":"hs25-0388305","numerator":166,"rate":0.85},"sort":[166,"hs25-0388305"]},{"_id":"hs25-0032900","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_SPD_2024

Файл: `queries/025_hedis_filter_SPD_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0012409","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0027","denominator":54,"doc_id":"hs24-0012409","measure_code":"SPD","numerator":54,"pcp_id":"PCP00034","rate":1},"sort":[1.0,"hs24-0012409"]},{"_id":"hs24-0015352","_index":"hed…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_SPD_2024

Файл: `queries/026_hedis_terms_SPD_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0299531","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denominator":178,"doc_id":"hs24-0299531","numerator":163,"rate":0.92},"sort":[163,"hs24-0299531"]},{"_id":"hs24-0328148","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_PPC_2025

Файл: `queries/027_hedis_filter_PPC_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0076009","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0020","denominator":153,"doc_id":"hs25-0076009","measure_code":"PPC","numerator":76,"pcp_id":"PCP02853","rate":0.5},"sort":[0.5,"hs25-0076009"]},{"_id":"hs25-0084291","_index":"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_PPC_2025

Файл: `queries/028_hedis_terms_PPC_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0359886","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"denominator":179,"doc_id":"hs25-0359886","numerator":155,"rate":0.87},"sort":[155,"hs25-0359886"]},{"_id":"hs25-0366959","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_OMW_2024

Файл: `queries/029_hedis_filter_OMW_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0215348","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0025","denominator":53,"doc_id":"hs24-0215348","measure_code":"OMW","numerator":53,"pcp_id":"PCP01986","rate":1},"sort":[1.0,"hs24-0215348"]},{"_id":"hs24-0218094","_index":"hed…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_OMW_2024

Файл: `queries/030_hedis_terms_OMW_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0023245","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denominator":164,"doc_id":"hs24-0023245","numerator":153,"rate":0.93},"sort":[153,"hs24-0023245"]},{"_id":"hs24-0067719","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_TRC_2025

Файл: `queries/031_hedis_filter_TRC_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0202510","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0031","denominator":89,"doc_id":"hs25-0202510","measure_code":"TRC","numerator":40,"pcp_id":"PCP04883","rate":0.45},"sort":[0.45,"hs25-0202510"]},{"_id":"hs25-0203172","_index":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_TRC_2025

Файл: `queries/032_hedis_terms_TRC_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0243899","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"denominator":176,"doc_id":"hs25-0243899","numerator":152,"rate":0.86},"sort":[152,"hs25-0243899"]},{"_id":"hs25-0322095","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_FUH_2024

Файл: `queries/033_hedis_filter_FUH_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0004755","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0002","denominator":4,"doc_id":"hs24-0004755","measure_code":"FUH","numerator":4,"pcp_id":"PCP04154","rate":1},"sort":[1.0,"hs24-0004755"]},{"_id":"hs24-0006186","_index":"hedis…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_FUH_2024

Файл: `queries/034_hedis_terms_FUH_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0220740","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denominator":192,"doc_id":"hs24-0220740","numerator":149,"rate":0.78},"sort":[149,"hs24-0220740"]},{"_id":"hs24-0277203","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_FUM_2025

Файл: `queries/035_hedis_filter_FUM_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0061185","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0038","denominator":153,"doc_id":"hs25-0061185","measure_code":"FUM","numerator":61,"pcp_id":"PCP02201","rate":0.4},"sort":[0.4,"hs25-0061185"]},{"_id":"hs25-0066964","_index":"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_FUM_2025

Файл: `queries/036_hedis_terms_FUM_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0288152","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"denominator":188,"doc_id":"hs25-0288152","numerator":154,"rate":0.82},"sort":[154,"hs25-0288152"]},{"_id":"hs25-0363182","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_AAB_2024

Файл: `queries/037_hedis_filter_AAB_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0207113","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0008","denominator":94,"doc_id":"hs24-0207113","measure_code":"AAB","numerator":94,"pcp_id":"PCP02240","rate":1},"sort":[1.0,"hs24-0207113"]},{"_id":"hs24-0209556","_index":"hed…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_AAB_2024

Файл: `queries/038_hedis_terms_AAB_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0085309","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"denominator":188,"doc_id":"hs24-0085309","numerator":145,"rate":0.77},"sort":[145,"hs24-0085309"]},{"_id":"hs24-0102966","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_filter_LBP_2025

Файл: `queries/039_hedis_filter_LBP_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0130729","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0040","denominator":183,"doc_id":"hs25-0130729","measure_code":"LBP","numerator":157,"pcp_id":"PCP00465","rate":0.86},"sort":[0.86,"hs25-0130729"]},{"_id":"hs25-0138031","_index…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_terms_LBP_2025

Файл: `queries/040_hedis_terms_LBP_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0010674","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"denominator":171,"doc_id":"hs25-0010674","numerator":153,"rate":0.89},"sort":[153,"hs25-0010674"]},{"_id":"hs25-0016648","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_owner0_2024

Файл: `queries/041_hedis_owner0_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0000000","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_SINGLE","doc_id":"hs24-0000000","payer_name":"control network Health Plan","rate":0.57},"sort":[0.57,"hs24-0000000"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_owner0_2025

Файл: `queries/042_hedis_owner0_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0000000","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_SINGLE","doc_id":"hs25-0000000","payer_name":"cancer patient Health Plan","rate":0.58},"sort":[0.58,"hs25-0000000"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_owner1_2024

Файл: `queries/043_hedis_owner1_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0000826","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"hs24-0000826","payer_name":"cancer primary Health Plan","rate":1},"sort":[1.0,"hs24-0000826"]},{"_id":"hs24-0002056","_index":"hedis_scorecard_2024_20240115083000…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_owner1_2025

Файл: `queries/044_hedis_owner1_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0000286","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"hs25-0000286","payer_name":"quality health Health Plan","rate":1},"sort":[1.0,"hs25-0000286"]},{"_id":"hs25-0000721","_index":"hedis_scorecard_2025_20250115083000…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_owner2_2024

Файл: `queries/045_hedis_owner2_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0000032","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0001","doc_id":"hs24-0000032","payer_name":"primary physician Health Plan","rate":1.0E300},"sort":[1.0E300,"hs24-0000032"]},{"_id":"hs24-0001476","_index":"hedis_scorecard_2024_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_owner2_2025

Файл: `queries/046_hedis_owner2_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0003945","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0001","doc_id":"hs25-0003945","payer_name":"clinic clinic Health Plan","rate":1},"sort":[1.0,"hs25-0003945"]},{"_id":"hs25-0004236","_index":"hedis_scorecard_2025_20250115083000…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_owner3_2024

Файл: `queries/047_hedis_owner3_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0012998","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0150","doc_id":"hs24-0012998","payer_name":"pediatric followup Health Plan","rate":1},"sort":[1.0,"hs24-0012998"]},{"_id":"hs24-0014840","_index":"hedis_scorecard_2024_202401150…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_owner3_2025

Файл: `queries/048_hedis_owner3_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0087242","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0150","doc_id":"hs25-0087242","payer_name":"health vaccination Health Plan","rate":1},"sort":[1.0,"hs25-0087242"]},{"_id":"hs25-0105179","_index":"hedis_scorecard_2025_202501150…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_owner4_2024

Файл: `queries/049_hedis_owner4_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0000020","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"","doc_id":"hs24-0000020","payer_name":"wellness clinic Health Plan","rate":0.87},"sort":[0.87,"hs24-0000020"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_owner4_2025

Файл: `queries/050_hedis_owner4_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0000020","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"data_owner_id":"","doc_id":"hs25-0000020","payer_name":"adherence screening Health Plan","rate":0.87},"sort":[0.87,"hs25-0000020"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_ties_rate

Файл: `queries/051_hedis_ties_rate.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0086422","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"doc_id":"hs25-0086422","rate":0},"sort":[0.0,"hs25-0086422"]},{"_id":"hs25-0086716","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"doc_id":"hs25-0086716","rate":0},"sort"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_ties_target_rate

Файл: `queries/052_hedis_ties_target_rate.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0192774","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"doc_id":"hs25-0192774","target_rate":0.5},"sort":[0.5,"hs25-0192774"]},{"_id":"hs25-0194220","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"doc_id":"hs25-0194220","target…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_ties_gap_count

Файл: `queries/053_hedis_ties_gap_count.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0067070","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"doc_id":"hs25-0067070","gap_count":0},"sort":[0,"hs25-0067070"]},{"_id":"hs25-0068616","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"doc_id":"hs25-0068616","gap_count":0…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_ties_compliant

Файл: `queries/054_hedis_ties_compliant.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0002899","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"compliant":false,"doc_id":"hs25-0002899"},"sort":[0,"hs25-0002899"]},{"_id":"hs25-0002910","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"compliant":false,"doc_id":"hs25-…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_ties_year_month

Файл: `queries/055_hedis_ties_year_month.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0026796","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"doc_id":"hs25-0026796","year_month":"2025-01"},"sort":["2025-01","hs25-0026796"]},{"_id":"hs25-0026913","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"doc_id":"hs25-00269…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### hedis_ties_pcp_id

Файл: `queries/056_hedis_ties_pcp_id.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs25-0012746","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"doc_id":"hs25-0012746","pcp_id":"PCP00029"},"sort":["PCP00029","hs25-0012746"]},{"_id":"hs25-0150460","_index":"hedis_scorecard_2025_20250115083000","_score":null,"_source":{"doc_id":"hs25-0150460…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range0_2024

Файл: `queries/057_medical_range0_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me24-0000033","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0000033","measure_code":"PROF","paid_amount":-1.0E300,"pmpm":0.5},"sort":[-1.0E300,"me24-0000033"]},{"_id":"me24-0000031","_index":"medical_expense_2024_20240115083000","_score":null…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range0_2025

Файл: `queries/058_medical_range0_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me25-0000033","_index":"medical_expense_2025_20250115083000","_score":null,"_source":{"doc_id":"me25-0000033","measure_code":"IP","paid_amount":-1.0E300,"pmpm":14.8},"sort":[-1.0E300,"me25-0000033"]},{"_id":"me25-0000031","_index":"medical_expense_2025_20250115083000","_score":null,…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range1_2024

Файл: `queries/059_medical_range1_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me24-0043182","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0043182","measure_code":"RAD","paid_amount":98.63,"pmpm":0.03},"sort":[98.63,"me24-0043182"]},{"_id":"me24-0063833","_index":"medical_expense_2024_20240115083000","_score":null,"_sou…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range1_2025

Файл: `queries/060_medical_range1_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me25-0049514","_index":"medical_expense_2025_20250115083000","_score":null,"_source":{"doc_id":"me25-0049514","measure_code":"RAD","paid_amount":99.69,"pmpm":0.2},"sort":[99.69,"me25-0049514"]},{"_id":"me25-0057212","_index":"medical_expense_2025_20250115083000","_score":null,"_sour…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range2_2024

Файл: `queries/061_medical_range2_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me24-0034407","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0034407","measure_code":"SNF","paid_amount":100006.22,"pmpm":45.07},"sort":[100006.22,"me24-0034407"]},{"_id":"me24-0005808","_index":"medical_expense_2024_20240115083000","_score":n…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range2_2025

Файл: `queries/062_medical_range2_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me25-0024024","_index":"medical_expense_2025_20250115083000","_score":null,"_source":{"doc_id":"me25-0024024","measure_code":"ER","paid_amount":100000.61,"pmpm":26.82},"sort":[100000.61,"me25-0024024"]},{"_id":"me25-0005519","_index":"medical_expense_2025_20250115083000","_score":nu…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range3_2024

Файл: `queries/063_medical_range3_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me24-0000032","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0000032","measure_code":"RX","paid_amount":1.0E300,"pmpm":28.05},"sort":[1.0E300,"me24-0000032"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range3_2025

Файл: `queries/064_medical_range3_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me25-0000032","_index":"medical_expense_2025_20250115083000","_score":null,"_source":{"doc_id":"me25-0000032","measure_code":"DME","paid_amount":1.0E300,"pmpm":10.84},"sort":[1.0E300,"me25-0000032"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range4_2024

Файл: `queries/065_medical_range4_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me24-0000033","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0000033","measure_code":"PROF","paid_amount":-1.0E300,"pmpm":0.5},"sort":[-1.0E300,"me24-0000033"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range4_2025

Файл: `queries/066_medical_range4_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me25-0000033","_index":"medical_expense_2025_20250115083000","_score":null,"_source":{"doc_id":"me25-0000033","measure_code":"IP","paid_amount":-1.0E300,"pmpm":14.8},"sort":[-1.0E300,"me25-0000033"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range5_2024

Файл: `queries/067_medical_range5_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me24-0000034","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0000034","measure_code":"ER","paid_amount":1.0E-300,"pmpm":2.75},"sort":[1.0E-300,"me24-0000034"]},{"_id":"me24-0000035","_index":"medical_expense_2024_20240115083000","_score":null,…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range5_2025

Файл: `queries/068_medical_range5_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me25-0000034","_index":"medical_expense_2025_20250115083000","_score":null,"_source":{"doc_id":"me25-0000034","measure_code":"RX","paid_amount":1.0E-300,"pmpm":14.59},"sort":[1.0E-300,"me25-0000034"]},{"_id":"me25-0000035","_index":"medical_expense_2025_20250115083000","_score":null…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range6_2024

Файл: `queries/069_medical_range6_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me24-0020208","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0020208","measure_code":"RAD","paid_amount":-499.1,"pmpm":-0.36},"sort":[-499.1,"me24-0020208"]},{"_id":"me24-0029201","_index":"medical_expense_2024_20240115083000","_score":null,"_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_range6_2025

Файл: `queries/070_medical_range6_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me25-0034221","_index":"medical_expense_2025_20250115083000","_score":null,"_source":{"doc_id":"me25-0034221","measure_code":"PROF","paid_amount":-499.24,"pmpm":-0.37},"sort":[-499.24,"me25-0034221"]},{"_id":"me25-0050165","_index":"medical_expense_2025_20250115083000","_score":null…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_missing_rate

Файл: `queries/081_medical_missing_rate.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me24-0000036","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"allowed_amount":168261.98,"category_name":"provider health annual","claim_count":985,"data_owner_id":"DO_0060","data_owner_name":"Owner DO_0060","denominator":347,"doc_id":"me24-0000036","e01":137…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### medical_sort_missing_first

Файл: `queries/083_medical_sort_missing_first.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me24-0000036","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0000036","rate":null},"sort":["-Infinity","me24-0000036"]},{"_id":"me24-0000037","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0000037"},"sor…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_admit_cnt_b1_cl1_2024

Файл: `queries/084_quality_sort_qp2_admit_cnt_b1_cl1_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-000286","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0023","doc_id":"qo24-000286","qp2_admit_cnt_b1_cl1":10,"qp2_admit_cnt_b6_cl6":5.706},"sort":[10.0,"qo24-000286"]},{"_id":"qo24-000847","_index":"quality_operational_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_admit_rate_b2_cl1_2025

Файл: `queries/085_quality_sort_qp2_admit_rate_b2_cl1_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-005734","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0144","doc_id":"qo25-005734","qp2_admit_rate_b1_cl1":5.7212,"qp2_admit_rate_b2_cl1":0.0294,"qp2_admit_rate_b6_cl6":9.5127},"sort":[0.0294,"qo25-005734"]},{"_id":"qo2…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_admit_pmpm_b3_cl1_2024

Файл: `queries/086_quality_sort_qp2_admit_pmpm_b3_cl1_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-000300","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0064","doc_id":"qo24-000300","qp2_admit_pmpm_b1_cl1":10.3392,"qp2_admit_pmpm_b3_cl1":29.9371,"qp2_admit_pmpm_b6_cl6":29.6577},"sort":[29.9371,"qo24-000300"]},{"_id":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_admit_obs_b4_cl1_2025

Файл: `queries/087_quality_sort_qp2_admit_obs_b4_cl1_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-002278","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0054","doc_id":"qo25-002278","qp2_admit_obs_b4_cl1":0.2932,"qp2_admit_obs_b6_cl6":37.1134},"sort":[0.2932,"qo25-002278"]},{"_id":"qo25-004664","_index":"quality_oper…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_admit_exp_b5_cl1_2024

Файл: `queries/088_quality_sort_qp2_admit_exp_b5_cl1_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-007570","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0139","doc_id":"qo24-007570","qp2_admit_exp_b1_cl1":29.1285,"qp2_admit_exp_b5_cl1":49.6899,"qp2_admit_exp_b6_cl6":12.6197},"sort":[49.6899,"qo24-007570"]},{"_id":"qo…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_er_cnt_b6_cl1_2025

Файл: `queries/089_quality_sort_qp2_er_cnt_b6_cl1_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-004242","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0042","doc_id":"qo25-004242","qp2_er_cnt_b1_cl1":37.9909,"qp2_er_cnt_b6_cl1":0.2736,"qp2_er_cnt_b6_cl6":51.3738},"sort":[0.2736,"qo25-004242"]},{"_id":"qo25-009548",…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_er_rate_b1_cl2_2024

Файл: `queries/090_quality_sort_qp2_er_rate_b1_cl2_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-004956","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0011","doc_id":"qo24-004956","qp2_er_rate_b1_cl1":67.7014,"qp2_er_rate_b1_cl2":68.7618,"qp2_er_rate_b6_cl6":19.2873},"sort":[68.7618,"qo24-004956"]},{"_id":"qo24-008…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_er_pmpm_b2_cl2_2025

Файл: `queries/091_quality_sort_qp2_er_pmpm_b2_cl2_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-000724","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0022","doc_id":"qo25-000724","qp2_er_pmpm_b1_cl1":66.7567,"qp2_er_pmpm_b2_cl2":0.0134,"qp2_er_pmpm_b6_cl6":63.4332},"sort":[0.0134,"qo25-000724"]},{"_id":"qo25-00180…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_er_obs_b3_cl2_2024

Файл: `queries/092_quality_sort_qp2_er_obs_b3_cl2_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-001695","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-001695","qp2_er_obs_b3_cl2":89.8258,"qp2_er_obs_b6_cl6":39.9879},"sort":[89.8258,"qo24-001695"]},{"_id":"qo24-004031","_index":"quality_operation…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_er_exp_b4_cl2_2025

Файл: `queries/093_quality_sort_qp2_er_exp_b4_cl2_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-005379","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-005379","qp2_er_exp_b4_cl2":0.7278},"sort":[0.7278,"qo25-005379"]},{"_id":"qo25-003818","_index":"quality_operational_extended_2025_2025011508300…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_readmit_cnt_b5_cl2_2024

Файл: `queries/094_quality_sort_qp2_readmit_cnt_b5_cl2_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-000372","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0074","doc_id":"qo24-000372","qp2_readmit_cnt_b1_cl1":56.4973,"qp2_readmit_cnt_b5_cl2":109.584,"qp2_readmit_cnt_b6_cl6":43.868},"sort":[109.584,"qo24-000372"]},{"_id…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_readmit_rate_b6_cl2_2025

Файл: `queries/095_quality_sort_qp2_readmit_rate_b6_cl2_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-009025","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-009025","qp2_readmit_rate_b6_cl2":0.5045},"sort":[0.5045,"qo25-009025"]},{"_id":"qo25-002561","_index":"quality_operational_extended_2025_2025011…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_readmit_pmpm_b1_cl3_2024

Файл: `queries/096_quality_sort_qp2_readmit_pmpm_b1_cl3_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-009409","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-009409","qp2_readmit_pmpm_b1_cl1":105.3996,"qp2_readmit_pmpm_b1_cl3":128.4212,"qp2_readmit_pmpm_b6_cl6":57.8026},"sort":[128.4212,"qo24-009409"]}…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_readmit_obs_b2_cl3_2025

Файл: `queries/097_quality_sort_qp2_readmit_obs_b2_cl3_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-008370","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0190","doc_id":"qo25-008370","qp2_readmit_obs_b2_cl3":1.6973,"qp2_readmit_obs_b6_cl6":45.9786},"sort":[1.6973,"qo25-008370"]},{"_id":"qo25-008286","_index":"quality_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_readmit_exp_b3_cl3_2024

Файл: `queries/098_quality_sort_qp2_readmit_exp_b3_cl3_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-005251","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-005251","qp2_readmit_exp_b1_cl1":135.9972,"qp2_readmit_exp_b3_cl3":149.9689,"qp2_readmit_exp_b6_cl6":147.8298},"sort":[149.9689,"qo24-005251"]},{…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_cost_cnt_b4_cl3_2025

Файл: `queries/099_quality_sort_qp2_cost_cnt_b4_cl3_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-002069","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-002069","qp2_cost_cnt_b1_cl1":60.0984,"qp2_cost_cnt_b4_cl3":0.7408,"qp2_cost_cnt_b6_cl6":62.7301},"sort":[0.7408,"qo25-002069"]},{"_id":"qo25-007…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_cost_rate_b5_cl3_2024

Файл: `queries/100_quality_sort_qp2_cost_rate_b5_cl3_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-008727","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-008727","qp2_cost_rate_b1_cl1":155.9262,"qp2_cost_rate_b5_cl3":169.5135,"qp2_cost_rate_b6_cl6":64.0642},"sort":[169.5135,"qo24-008727"]},{"_id":"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_cost_pmpm_b6_cl3_2025

Файл: `queries/101_quality_sort_qp2_cost_pmpm_b6_cl3_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-000619","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-000619","qp2_cost_pmpm_b1_cl1":166.6549,"qp2_cost_pmpm_b6_cl3":0.3152,"qp2_cost_pmpm_b6_cl6":90.7106},"sort":[0.3152,"qo25-000619"]},{"_id":"qo25…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_cost_obs_b1_cl4_2024

Файл: `queries/102_quality_sort_qp2_cost_obs_b1_cl4_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-002082","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0073","doc_id":"qo24-002082","qp2_cost_obs_b1_cl1":144.3052,"qp2_cost_obs_b1_cl4":188.2415,"qp2_cost_obs_b6_cl6":92.1622},"sort":[188.2415,"qo24-002082"]},{"_id":"qo…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_cost_exp_b2_cl4_2025

Файл: `queries/103_quality_sort_qp2_cost_exp_b2_cl4_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-002816","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0021","doc_id":"qo25-002816","qp2_cost_exp_b1_cl1":82.7992,"qp2_cost_exp_b2_cl4":2.0009,"qp2_cost_exp_b6_cl6":14.8593},"sort":[2.0009,"qo25-002816"]},{"_id":"qo25-00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_util_cnt_b3_cl4_2024

Файл: `queries/104_quality_sort_qp2_util_cnt_b3_cl4_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-009975","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-009975","qp2_util_cnt_b3_cl4":208.9444,"qp2_util_cnt_b6_cl6":195.4349},"sort":[208.9444,"qo24-009975"]},{"_id":"qo24-008129","_index":"quality_op…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_util_rate_b4_cl4_2025

Файл: `queries/105_quality_sort_qp2_util_rate_b4_cl4_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-000374","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0140","doc_id":"qo25-000374","qp2_util_rate_b1_cl1":145.5836,"qp2_util_rate_b4_cl4":0.0309},"sort":[0.0309,"qo25-000374"]},{"_id":"qo25-001689","_index":"quality_ope…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_util_pmpm_b5_cl4_2024

Файл: `queries/106_quality_sort_qp2_util_pmpm_b5_cl4_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-000907","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-000907","qp2_util_pmpm_b1_cl1":137.7696,"qp2_util_pmpm_b5_cl4":229.7814,"qp2_util_pmpm_b6_cl6":182.6481},"sort":[229.7814,"qo24-000907"]},{"_id":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_util_obs_b6_cl4_2025

Файл: `queries/107_quality_sort_qp2_util_obs_b6_cl4_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-002861","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-002861","qp2_util_obs_b6_cl4":0.4219},"sort":[0.4219,"qo25-002861"]},{"_id":"qo25-005019","_index":"quality_operational_extended_2025_20250115083…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_util_exp_b1_cl5_2024

Файл: `queries/108_quality_sort_qp2_util_exp_b1_cl5_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-000416","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0039","doc_id":"qo24-000416","qp2_util_exp_b1_cl1":47.4984,"qp2_util_exp_b1_cl5":248.0324,"qp2_util_exp_b6_cl6":142.9306},"sort":[248.0324,"qo24-000416"]},{"_id":"qo…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_rx_cnt_b2_cl5_2025

Файл: `queries/109_quality_sort_qp2_rx_cnt_b2_cl5_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-008000","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0002","doc_id":"qo25-008000","qp2_rx_cnt_b2_cl5":1.7687},"sort":[1.7687,"qo25-008000"]},{"_id":"qo25-000821","_index":"quality_operational_extended_2025_202501150830…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_rx_rate_b3_cl5_2024

Файл: `queries/110_quality_sort_qp2_rx_rate_b3_cl5_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-007197","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-007197","qp2_rx_rate_b1_cl1":26.9562,"qp2_rx_rate_b3_cl5":268.4449,"qp2_rx_rate_b6_cl6":240.8209},"sort":[268.4449,"qo24-007197"]},{"_id":"qo24-0…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_rx_pmpm_b4_cl5_2025

Файл: `queries/111_quality_sort_qp2_rx_pmpm_b4_cl5_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-001559","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-001559","qp2_rx_pmpm_b1_cl1":40.8827,"qp2_rx_pmpm_b4_cl5":4.6911,"qp2_rx_pmpm_b6_cl6":60.7358},"sort":[4.6911,"qo25-001559"]},{"_id":"qo25-007326…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_rx_obs_b5_cl5_2024

Файл: `queries/112_quality_sort_qp2_rx_obs_b5_cl5_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-004744","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0048","doc_id":"qo24-004744","qp2_rx_obs_b1_cl1":16.9587,"qp2_rx_obs_b5_cl5":289.9073,"qp2_rx_obs_b6_cl6":274.7439},"sort":[289.9073,"qo24-004744"]},{"_id":"qo24-000…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_rx_exp_b6_cl5_2025

Файл: `queries/113_quality_sort_qp2_rx_exp_b6_cl5_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-000219","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-000219","qp2_rx_exp_b6_cl5":0.3552,"qp2_rx_exp_b6_cl6":7.0646},"sort":[0.3552,"qo25-000219"]},{"_id":"qo25-007092","_index":"quality_operational_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_lab_cnt_b1_cl6_2024

Файл: `queries/114_quality_sort_qp2_lab_cnt_b1_cl6_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-002003","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-002003","qp2_lab_cnt_b1_cl1":251.2564,"qp2_lab_cnt_b1_cl6":307.7514},"sort":[307.7514,"qo24-002003"]},{"_id":"qo24-009315","_index":"quality_oper…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_lab_rate_b2_cl6_2025

Файл: `queries/115_quality_sort_qp2_lab_rate_b2_cl6_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-008998","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0044","doc_id":"qo25-008998","qp2_lab_rate_b1_cl1":212.2566,"qp2_lab_rate_b2_cl6":1.6039,"qp2_lab_rate_b6_cl6":260.7235},"sort":[1.6039,"qo25-008998"]},{"_id":"qo25-…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_lab_pmpm_b3_cl6_2024

Файл: `queries/116_quality_sort_qp2_lab_pmpm_b3_cl6_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-002488","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0047","doc_id":"qo24-002488","qp2_lab_pmpm_b1_cl1":255.1276,"qp2_lab_pmpm_b3_cl6":328.3781,"qp2_lab_pmpm_b6_cl6":127.2677},"sort":[328.3781,"qo24-002488"]},{"_id":"q…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_lab_obs_b4_cl6_2025

Файл: `queries/117_quality_sort_qp2_lab_obs_b4_cl6_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-008007","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-008007","qp2_lab_obs_b1_cl1":251.5627,"qp2_lab_obs_b4_cl6":5.9974,"qp2_lab_obs_b6_cl6":245.9491},"sort":[5.9974,"qo25-008007"]},{"_id":"qo25-0073…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_lab_exp_b5_cl6_2024

Файл: `queries/118_quality_sort_qp2_lab_exp_b5_cl6_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-001868","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0064","doc_id":"qo24-001868","qp2_lab_exp_b1_cl1":193.3087,"qp2_lab_exp_b5_cl6":346.2405,"qp2_lab_exp_b6_cl6":76.3615},"sort":[346.2405,"qo24-001868"]},{"_id":"qo24-…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_img_cnt_b6_cl6_2025

Файл: `queries/119_quality_sort_qp2_img_cnt_b6_cl6_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-000768","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0039","doc_id":"qo25-000768","qp2_img_cnt_b1_cl1":56.6062,"qp2_img_cnt_b6_cl6":0.0985},"sort":[0.0985,"qo25-000768"]},{"_id":"qo25-004515","_index":"quality_operatio…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_img_rate_b1_cl1_2024

Файл: `queries/120_quality_sort_qp2_img_rate_b1_cl1_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-009478","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0122","doc_id":"qo24-009478","qp2_img_rate_b1_cl1":368.6293,"qp2_img_rate_b6_cl6":285.594},"sort":[368.6293,"qo24-009478"]},{"_id":"qo24-007306","_index":"quality_op…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_img_pmpm_b2_cl1_2025

Файл: `queries/121_quality_sort_qp2_img_pmpm_b2_cl1_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-002990","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0056","doc_id":"qo25-002990","qp2_img_pmpm_b1_cl1":333.5972,"qp2_img_pmpm_b2_cl1":1.089,"qp2_img_pmpm_b6_cl6":148.5341},"sort":[1.089,"qo25-002990"]},{"_id":"qo25-00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_img_obs_b3_cl1_2024

Файл: `queries/122_quality_sort_qp2_img_obs_b3_cl1_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-004997","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-004997","qp2_img_obs_b1_cl1":87.2006,"qp2_img_obs_b3_cl1":388.455,"qp2_img_obs_b6_cl6":136.1883},"sort":[388.455,"qo24-004997"]},{"_id":"qo24-000…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_img_exp_b4_cl1_2025

Файл: `queries/123_quality_sort_qp2_img_exp_b4_cl1_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-008519","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-008519","qp2_img_exp_b1_cl1":27.1319,"qp2_img_exp_b4_cl1":4.7164,"qp2_img_exp_b6_cl6":51.6747},"sort":[4.7164,"qo25-008519"]},{"_id":"qo25-000792…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_ov_cnt_b5_cl1_2024

Файл: `queries/124_quality_sort_qp2_ov_cnt_b5_cl1_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-005543","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-005543","qp2_ov_cnt_b1_cl1":70.9143,"qp2_ov_cnt_b5_cl1":406.6607,"qp2_ov_cnt_b6_cl6":269.8596},"sort":[406.6607,"qo24-005543"]},{"_id":"qo24-0099…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_ov_rate_b6_cl1_2025

Файл: `queries/125_quality_sort_qp2_ov_rate_b6_cl1_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-003755","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-003755","qp2_ov_rate_b1_cl1":115.8099,"qp2_ov_rate_b6_cl1":1.4943,"qp2_ov_rate_b6_cl6":268.3963},"sort":[1.4943,"qo25-003755"]},{"_id":"qo25-0092…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_ov_pmpm_b1_cl2_2024

Файл: `queries/126_quality_sort_qp2_ov_pmpm_b1_cl2_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-004041","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-004041","qp2_ov_pmpm_b1_cl1":138.8801,"qp2_ov_pmpm_b1_cl2":429.8481,"qp2_ov_pmpm_b6_cl6":390.9649},"sort":[429.8481,"qo24-004041"]},{"_id":"qo24-…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_ov_obs_b2_cl2_2025

Файл: `queries/127_quality_sort_qp2_ov_obs_b2_cl2_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-002623","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-002623","qp2_ov_obs_b1_cl1":78.225,"qp2_ov_obs_b2_cl2":0.8654,"qp2_ov_obs_b6_cl6":230.9478},"sort":[0.8654,"qo25-002623"]},{"_id":"qo25-008986","…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_ov_exp_b3_cl2_2024

Файл: `queries/128_quality_sort_qp2_ov_exp_b3_cl2_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-009317","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-009317","qp2_ov_exp_b1_cl1":344.2809,"qp2_ov_exp_b3_cl2":449.2509,"qp2_ov_exp_b6_cl6":20.7789},"sort":[449.2509,"qo24-009317"]},{"_id":"qo24-0045…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_snf_cnt_b4_cl2_2025

Файл: `queries/129_quality_sort_qp2_snf_cnt_b4_cl2_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-006827","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-006827","qp2_snf_cnt_b1_cl1":41.1138,"qp2_snf_cnt_b4_cl2":2.5272,"qp2_snf_cnt_b6_cl6":166.6227},"sort":[2.5272,"qo25-006827"]},{"_id":"qo25-00381…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_snf_rate_b5_cl2_2024

Файл: `queries/130_quality_sort_qp2_snf_rate_b5_cl2_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-005253","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-005253","qp2_snf_rate_b1_cl1":14.0385,"qp2_snf_rate_b5_cl2":468.1061,"qp2_snf_rate_b6_cl6":220.4777},"sort":[468.1061,"qo24-005253"]},{"_id":"qo2…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_snf_pmpm_b6_cl2_2025

Файл: `queries/131_quality_sort_qp2_snf_pmpm_b6_cl2_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-007572","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_0070","doc_id":"qo25-007572","qp2_snf_pmpm_b1_cl1":336.5256,"qp2_snf_pmpm_b6_cl2":3.6479,"qp2_snf_pmpm_b6_cl6":403.7077},"sort":[3.6479,"qo25-007572"]},{"_id":"qo25-…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_snf_obs_b1_cl3_2024

Файл: `queries/132_quality_sort_qp2_snf_obs_b1_cl3_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-000606","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0027","doc_id":"qo24-000606","qp2_snf_obs_b1_cl1":318.0645,"qp2_snf_obs_b1_cl3":478.5208,"qp2_snf_obs_b6_cl6":125.4996},"sort":[478.5208,"qo24-000606"]},{"_id":"qo24…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_snf_exp_b2_cl3_2025

Файл: `queries/133_quality_sort_qp2_snf_exp_b2_cl3_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-004283","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-004283","qp2_snf_exp_b1_cl1":120.1679,"qp2_snf_exp_b2_cl3":0.2558,"qp2_snf_exp_b6_cl6":409.1758},"sort":[0.2558,"qo25-004283"]},{"_id":"qo25-0080…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_hh_cnt_b3_cl3_2024

Файл: `queries/134_quality_sort_qp2_hh_cnt_b3_cl3_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-003699","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-003699","qp2_hh_cnt_b1_cl1":4.4238,"qp2_hh_cnt_b3_cl3":509.3157,"qp2_hh_cnt_b6_cl6":218.6969},"sort":[509.3157,"qo24-003699"]},{"_id":"qo24-00567…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_hh_rate_b4_cl3_2025

Файл: `queries/135_quality_sort_qp2_hh_rate_b4_cl3_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-003325","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-003325","qp2_hh_rate_b1_cl1":257.411,"qp2_hh_rate_b4_cl3":3.6436,"qp2_hh_rate_b6_cl6":24.5307},"sort":[3.6436,"qo25-003325"]},{"_id":"qo25-002067…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_hh_pmpm_b5_cl3_2024

Файл: `queries/136_quality_sort_qp2_hh_pmpm_b5_cl3_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-004595","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-004595","qp2_hh_pmpm_b1_cl1":290.3508,"qp2_hh_pmpm_b5_cl3":527.4462},"sort":[527.4462,"qo24-004595"]},{"_id":"qo24-006125","_index":"quality_oper…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_hh_obs_b6_cl3_2025

Файл: `queries/137_quality_sort_qp2_hh_obs_b6_cl3_2025.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-000107","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo25-000107","qp2_hh_obs_b1_cl1":176.1096,"qp2_hh_obs_b6_cl3":2.1508,"qp2_hh_obs_b6_cl6":245.8283},"sort":[2.1508,"qo25-000107"]},{"_id":"qo25-001366"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_sort_qp2_hh_exp_b1_cl4_2024

Файл: `queries/138_quality_sort_qp2_hh_exp_b1_cl4_2024.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo24-006309","_index":"quality_operational_extended_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_BIG","doc_id":"qo24-006309","qp2_hh_exp_b1_cl1":390.1812,"qp2_hh_exp_b1_cl4":541.6502},"sort":[541.6502,"qo24-006309"]},{"_id":"qo24-000191","_index":"quality_operat…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_owner0

Файл: `queries/139_quality_owner0.json`, различий: 2

```diff
$.hits.hits.length:
  - golden: 2
  + actual: 1
$.hits.total.value:
  - golden: 2
  + actual: 1
```

### quality_owner1

Файл: `queries/140_quality_owner1.json`, различий: 1

```diff
$.hits.total.value:
  - golden: 9998
  + actual: 4999
```

### quality_owner2

Файл: `queries/141_quality_owner2.json`, различий: 54

```diff
$.hits.hits[0]._id:
  - golden: "qo25-004544"
  + actual: "qo24-001258"
$.hits.hits[0]._index:
  - golden: "quality_operational_extended_2025_20250115083000"
  + actual: "quality_operational_extended_2024_20240115083000"
$.hits.hits[0]._source.doc_id:
  - golden: "qo25-004544"
  + actual: "qo24-001258"
$.hits.hits[0]._source.qp2_admit_cnt_b1_cl1:
  - golden: 9.9
  + actual: 9.7
$.hits.hits[0].sort[0]:
  - golden: 9.9
  + actual: 9.7
$.hits.hits[0].sort[1]:
  - golden: "qo25-004544"
  + actual: "qo24-001258"
$.hits.hits[1]._id:
  - golden: "qo25-004292"
  + actual: "qo24-002262"
$.hits.hits[1]._index:
  - golden: "quality_operational_extended_2025_20250115083000"
  + actual: "quality_operational_extended_2024_20240115083000"
$.hits.hits[1]._source.doc_id:
  - golden: "qo25-004292"
  + actual: "qo24-002262"
$.hits.hits[1]._source.qp2_admit_cnt_b1_cl1:
  - golden: 9.8
  + actual: 9.7
$.hits.hits[1].sort[0]:
  - golden: 9.8
  + actual: 9.7
$.hits.hits[1].sort[1]:
  - golden: "qo25-004292"
  + actual: "qo24-002262"
$.hits.hits[2]._id:
  - golden: "qo25-006426"
  + actual: "qo24-008708"
$.hits.hits[2]._index:
  - golden: "quality_operational_extended_2025_20250115083000"
  + actual: "quality_operational_extended_2024_20240115083000"
$.hits.hits[2]._source.doc_id:
  - golden: "qo25-006426"
  + actual: "qo24-008708"
$.hits.hits[2]._source.qp2_admit_cnt_b1_cl1:
  - golden: 9.8
  + actual: 9.7
$.hits.hits[2].sort[0]:
  - golden: 9.8
  + actual: 9.7
$.hits.hits[2].sort[1]:
  - golden: "qo25-006426"
  + actual: "qo24-008708"
$.hits.hits[3]._id:
  - golden: "qo24-001258"
  + actual: "qo24-003012"
$.hits.hits[3]._source.doc_id:
  - golden: "qo24-001258"
  + actual: "qo24-003012"
$.hits.hits[3]._source.qp2_admit_cnt_b1_cl1:
  - golden: 9.7
  + actual: 9.6
$.hits.hits[3].sort[0]:
  - golden: 9.7
  + actual: 9.6
$.hits.hits[3].sort[1]:
  - golden: "qo24-001258"
  + actual: "qo24-003012"
$.hits.hits[4]._id:
  - golden: "qo24-002262"
  + actual: "qo24-004438"
$.hits.hits[4]._source.doc_id:
  - golden: "qo24-002262"
  + actual: "qo24-004438"
$.hits.hits[4]._source.qp2_admit_cnt_b1_cl1:
  - golden: 9.7
  + actual: 9.6
$.hits.hits[4].sort[0]:
  - golden: 9.7
  + actual: 9.6
$.hits.hits[4].sort[1]:
  - golden: "qo24-002262"
  + actual: "qo24-004438"
$.hits.hits[5]._id:
  - golden: "qo24-008708"
  + actual: "qo24-006512"
$.hits.hits[5]._source.doc_id:
  - golden: "qo24-008708"
  + actual: "qo24-006512"
```

### quality_owner3

Файл: `queries/142_quality_owner3.json`, различий: 8

```diff
$.hits.hits.length:
  - golden: 2
  + actual: 1
$.hits.hits[0]._id:
  - golden: "qo25-000020"
  + actual: "qo24-000020"
$.hits.hits[0]._index:
  - golden: "quality_operational_extended_2025_20250115083000"
  + actual: "quality_operational_extended_2024_20240115083000"
$.hits.hits[0]._source.doc_id:
  - golden: "qo25-000020"
  + actual: "qo24-000020"
$.hits.hits[0]._source.qp2_admit_cnt_b1_cl1:
  - golden: 8
  + actual: 2.6
$.hits.hits[0].sort[0]:
  - golden: 8.0
  + actual: 2.6
$.hits.hits[0].sort[1]:
  - golden: "qo25-000020"
  + actual: "qo24-000020"
$.hits.total.value:
  - golden: 2
  + actual: 1
```

### quality_aggs_admit_cnt

Файл: `queries/143_quality_aggs_admit_cnt.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"b1":{"value":5177.3},"b2":{"value":5182.811299999999},"b3":{"value":4916.1675},"b4":{"value":4910.4526000000005},"b5":{"value":5128.6416},"b6":{"value":5032.8404},"doc_count":1215,"key":"DO_BIG"},{"b1":{"value":145.0},"b2":{"value":159.5275},"b3":{"value":141.4594},"b4":{"v…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":2440}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_aggs_er_cnt

Файл: `queries/144_quality_aggs_er_cnt.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"b1":{"value":31349.3318},"b2":{"value":31415.3233},"b3":{"value":31375.8295},"b4":{"value":31025.9226},"b5":{"value":32073.3248},"b6":{"value":31658.5481},"doc_count":1279,"key":"DO_BIG"},{"b1":{"value":1237.9164},"b2":{"value":1000.7297},"b3":{"value":1086.4774},"b4":{"val…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":2499}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_aggs_readmit_cnt

Файл: `queries/145_quality_aggs_readmit_cnt.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"b1":{"value":55073.7868},"b2":{"value":56888.8202},"b3":{"value":57034.86259999999},"b4":{"value":54728.4545},"b5":{"value":56789.2229},"b6":{"value":53837.6851},"doc_count":1215,"key":"DO_BIG"},{"b1":{"value":1498.0883000000001},"b2":{"value":1449.7912000000001},"b3":{"val…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":2440}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_aggs_cost_cnt

Файл: `queries/146_quality_aggs_cost_cnt.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"b1":{"value":85248.8493},"b2":{"value":82157.3754},"b3":{"value":83354.3639},"b4":{"value":84522.1937},"b5":{"value":83416.3758},"b6":{"value":82164.7463},"doc_count":1279,"key":"DO_BIG"},{"b1":{"value":2918.1071},"b2":{"value":2566.5697},"b3":{"value":3331.6409},"b4":{"val…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":2499}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_aggs_util_cnt

Файл: `queries/147_quality_aggs_util_cnt.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"b1":{"value":104318.4909},"b2":{"value":105613.6189},"b3":{"value":109220.7801},"b4":{"value":103143.152},"b5":{"value":107541.8236},"b6":{"value":106193.6347},"doc_count":1215,"key":"DO_BIG"},{"b1":{"value":3060.652},"b2":{"value":3011.2838},"b3":{"value":2855.612100000000…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":2440}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_aggs_rx_cnt

Файл: `queries/148_quality_aggs_rx_cnt.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"b1":{"value":138198.5305},"b2":{"value":138029.4083},"b3":{"value":137691.35},"b4":{"value":132040.9456},"b5":{"value":138658.7781},"b6":{"value":141328.1462},"doc_count":1279,"key":"DO_BIG"},{"b1":{"value":5105.9538},"b2":{"value":4372.4211},"b3":{"value":3994.5409},"b4":{…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":2499}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_aggs_lab_cnt

Файл: `queries/149_quality_aggs_lab_cnt.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"b1":{"value":156076.95620000002},"b2":{"value":153708.873},"b3":{"value":153938.1599},"b4":{"value":153601.2469},"b5":{"value":157866.39669999998},"b6":{"value":154061.1724},"doc_count":1215,"key":"DO_BIG"},{"b1":{"value":3704.4727999999996},"b2":{"value":3710.7124000000003…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":2440}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_aggs_img_cnt

Файл: `queries/150_quality_aggs_img_cnt.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"b1":{"value":188484.2037},"b2":{"value":193205.0436},"b3":{"value":183527.0834},"b4":{"value":192753.0693},"b5":{"value":183552.6208},"b6":{"value":191566.4013},"doc_count":1279,"key":"DO_BIG"},{"b1":{"value":6490.471},"b2":{"value":6374.8162},"b3":{"value":6497.81759999999…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":2499}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_aggs_ov_cnt

Файл: `queries/151_quality_aggs_ov_cnt.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"b1":{"value":199772.54260000002},"b2":{"value":211566.4856},"b3":{"value":209507.7328},"b4":{"value":206626.488},"b5":{"value":204791.93480000002},"b6":{"value":210035.626},"doc_count":1215,"key":"DO_BIG"},{"b1":{"value":5864.5470000000005},"b2":{"value":6020.706},"b3":{"va…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2024]","resource.id":"quality_operational_extended_2024","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2024","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":2440}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### quality_aggs_snf_cnt

Файл: `queries/152_quality_aggs_snf_cnt.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"b1":{"value":238484.1478},"b2":{"value":240055.2197},"b3":{"value":241276.8244},"b4":{"value":248386.3534},"b5":{"value":235837.2312},"b6":{"value":241766.9685},"doc_count":1279,"key":"DO_BIG"},{"b1":{"value":6474.197700000001},"b2":{"value":8587.3743},"b3":{"value":8571.18…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":2499}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_BCS_2024

Файл: `queries/153_agg_rate_by_pcp_BCS_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":51.0},"doc_count":1,"key":"PCP00486","num":{"value":51.0},"rate":{"value":1.0}},{"den":{"value":3.0},"doc_count":1,"key":"PCP00186","num":{"value":3.0},"rate":{"value":1.0}},{"den":{"value":170.0},"doc_count":1,"key":"PCP00476","num":{"value":169.0},"rate":{"val…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20053}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_BCS_2024

Файл: `queries/154_agg_stats_BCS_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1573,"key":"2024-01","s":{"avg":2.530776911076443,"count":1282,"max":297.919,"min":-332.434,"sum":3244.456}},{"doc_count":1682,"key":"2024-02","s":{"avg":-3.8937200902934537,"count":1329,"max":332.039,"min":-341.703,"sum":-5174.754}},{"doc_count":1592,"key":"2024…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20053}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_CCS_2025

Файл: `queries/155_agg_rate_by_pcp_CCS_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":141.0},"doc_count":2,"key":"PCP00155","num":{"value":133.0},"rate":{"value":0.9432624113475178}},{"den":{"value":17.0},"doc_count":1,"key":"PCP00517","num":{"value":16.0},"rate":{"value":0.9411764705882353}},{"den":{"value":170.0},"doc_count":1,"key":"PCP00596",…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20017}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_CCS_2025

Файл: `queries/156_agg_stats_CCS_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1644,"key":"2025-01","s":{"avg":-1.4822981651376146,"count":1308,"max":284.534,"min":-290.884,"sum":-1938.846}},{"doc_count":1701,"key":"2025-02","s":{"avg":-1.1925741983594333,"count":1341,"max":318.583,"min":-285.657,"sum":-1599.2420000000002}},{"doc_count":170…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20017}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_COL_2024

Файл: `queries/157_agg_rate_by_pcp_COL_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":349.0},"doc_count":5,"key":"PCP00193","num":{"value":324.0},"rate":{"value":0.9283667621776505}},{"den":{"value":221.0},"doc_count":2,"key":"PCP00764","num":{"value":205.0},"rate":{"value":0.9276018099547512}},{"den":{"value":52.0},"doc_count":2,"key":"PCP00549"…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19956}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_COL_2024

Файл: `queries/158_agg_stats_COL_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1667,"key":"2024-01","s":{"avg":-0.022630699088146012,"count":1316,"max":324.543,"min":-336.88,"sum":-29.782000000000153}},{"doc_count":1589,"key":"2024-02","s":{"avg":2.2937588141025644,"count":1248,"max":318.335,"min":-307.828,"sum":2862.6110000000003}},{"doc_c…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19956}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_CDC_2025

Файл: `queries/159_agg_rate_by_pcp_CDC_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":5.0},"doc_count":1,"key":"PCP00176","num":{"value":5.0},"rate":{"value":1.0}},{"den":{"value":3.0},"doc_count":1,"key":"PCP00015","num":{"value":3.0},"rate":{"value":1.0}},{"den":{"value":113.0},"doc_count":1,"key":"PCP00182","num":{"value":112.0},"rate":{"value…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20018}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_CDC_2025

Файл: `queries/160_agg_stats_CDC_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1730,"key":"2025-01","s":{"avg":8.06028520371694,"count":1399,"max":297.571,"min":-302.357,"sum":11276.339}},{"doc_count":1682,"key":"2025-02","s":{"avg":2.8209895052473763,"count":1334,"max":296.651,"min":-313.888,"sum":3763.2}},{"doc_count":1712,"key":"2025-03"…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20018}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_CBP_2024

Файл: `queries/161_agg_rate_by_pcp_CBP_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":225.0},"doc_count":2,"key":"PCP00428","num":{"value":221.0},"rate":{"value":0.9822222222222222}},{"den":{"value":134.0},"doc_count":1,"key":"PCP00693","num":{"value":130.0},"rate":{"value":0.9701492537313433}},{"den":{"value":37.0},"doc_count":2,"key":"PCP00328"…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20195}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_CBP_2024

Файл: `queries/162_agg_stats_CBP_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1767,"key":"2024-01","s":{"avg":0.5568655761024182,"count":1406,"max":322.876,"min":-348.34,"sum":782.9529999999999}},{"doc_count":1634,"key":"2024-02","s":{"avg":2.654304447852761,"count":1304,"max":384.683,"min":-275.206,"sum":3461.213}},{"doc_count":1658,"key"…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20195}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_AMM_2025

Файл: `queries/163_agg_rate_by_pcp_AMM_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":85.0},"doc_count":2,"key":"PCP00417","num":{"value":80.0},"rate":{"value":0.9411764705882353}},{"den":{"value":82.0},"doc_count":2,"key":"PCP00971","num":{"value":77.0},"rate":{"value":0.9390243902439024}},{"den":{"value":55.0},"doc_count":1,"key":"PCP00716","nu…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20115}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_AMM_2025

Файл: `queries/164_agg_stats_AMM_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1724,"key":"2025-01","s":{"avg":-1.2482708333333332,"count":1344,"max":384.661,"min":-403.576,"sum":-1677.676}},{"doc_count":1593,"key":"2025-02","s":{"avg":-2.7570996784565915,"count":1244,"max":298.048,"min":-301.594,"sum":-3429.832}},{"doc_count":1672,"key":"2…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20115}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_ADD_2024

Файл: `queries/165_agg_rate_by_pcp_ADD_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":119.0},"doc_count":1,"key":"PCP00553","num":{"value":118.0},"rate":{"value":0.9915966386554622}},{"den":{"value":225.0},"doc_count":2,"key":"PCP00718","num":{"value":222.0},"rate":{"value":0.9866666666666667}},{"den":{"value":201.0},"doc_count":2,"key":"PCP00167…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20023}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_ADD_2024

Файл: `queries/166_agg_stats_ADD_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1632,"key":"2024-01","s":{"avg":1.8689350850077278,"count":1294,"max":332.006,"min":-403.681,"sum":2418.4019999999996}},{"doc_count":1645,"key":"2024-02","s":{"avg":4.529404996214988,"count":1321,"max":405.472,"min":-326.829,"sum":5983.344}},{"doc_count":1710,"ke…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20023}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_W30_2025

Файл: `queries/167_agg_rate_by_pcp_W30_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":42.0},"doc_count":1,"key":"PCP00028","num":{"value":40.0},"rate":{"value":0.9523809523809523}},{"den":{"value":91.0},"doc_count":1,"key":"PCP00183","num":{"value":86.0},"rate":{"value":0.945054945054945}},{"den":{"value":222.0},"doc_count":4,"key":"PCP00216","nu…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19938}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_W30_2025

Файл: `queries/168_agg_stats_W30_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1638,"key":"2025-01","s":{"avg":0.6929682662538696,"count":1292,"max":302.768,"min":-366.478,"sum":895.3149999999996}},{"doc_count":1659,"key":"2025-02","s":{"avg":-0.3211088739746461,"count":1341,"max":342.812,"min":-411.347,"sum":-430.6070000000004}},{"doc_coun…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19938}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_WCV_2024

Файл: `queries/169_agg_rate_by_pcp_WCV_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":153.0},"doc_count":1,"key":"PCP00887","num":{"value":141.0},"rate":{"value":0.9215686274509803}},{"den":{"value":121.0},"doc_count":1,"key":"PCP00323","num":{"value":109.0},"rate":{"value":0.9008264462809917}},{"den":{"value":277.0},"doc_count":3,"key":"PCP00617…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20213}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_WCV_2024

Файл: `queries/170_agg_stats_WCV_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1736,"key":"2024-01","s":{"avg":-0.697597725657427,"count":1407,"max":318.402,"min":-310.977,"sum":-981.5199999999998}},{"doc_count":1651,"key":"2024-02","s":{"avg":2.5272233962264146,"count":1325,"max":333.279,"min":-310.132,"sum":3348.5709999999995}},{"doc_coun…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20213}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_IMA_2025

Файл: `queries/171_agg_rate_by_pcp_IMA_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":17.0},"doc_count":1,"key":"PCP00896","num":{"value":17.0},"rate":{"value":1.0}},{"den":{"value":9.0},"doc_count":1,"key":"PCP00444","num":{"value":9.0},"rate":{"value":1.0}},{"den":{"value":7.0},"doc_count":1,"key":"PCP00473","num":{"value":7.0},"rate":{"value":…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20232}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_IMA_2025

Файл: `queries/172_agg_stats_IMA_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1650,"key":"2025-01","s":{"avg":2.195357414448669,"count":1315,"max":351.148,"min":-304.688,"sum":2886.895}},{"doc_count":1678,"key":"2025-02","s":{"avg":3.5999104367135457,"count":1351,"max":357.067,"min":-287.341,"sum":4863.479}},{"doc_count":1709,"key":"2025-0…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20232}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_CIS_2024

Файл: `queries/173_agg_rate_by_pcp_CIS_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":193.0},"doc_count":1,"key":"PCP00625","num":{"value":189.0},"rate":{"value":0.9792746113989638}},{"den":{"value":98.0},"doc_count":1,"key":"PCP00473","num":{"value":95.0},"rate":{"value":0.9693877551020408}},{"den":{"value":60.0},"doc_count":1,"key":"PCP00394","…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20324}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_CIS_2024

Файл: `queries/174_agg_stats_CIS_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1671,"key":"2024-01","s":{"avg":-2.670693847294292,"count":1349,"max":313.24,"min":-310.332,"sum":-3602.766}},{"doc_count":1657,"key":"2024-02","s":{"avg":4.27178675904542,"count":1299,"max":352.467,"min":-307.509,"sum":5549.051}},{"doc_count":1672,"key":"2024-03…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20324}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_SPC_2025

Файл: `queries/175_agg_rate_by_pcp_SPC_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":99.0},"doc_count":2,"key":"PCP00431","num":{"value":91.0},"rate":{"value":0.9191919191919192}},{"den":{"value":153.0},"doc_count":1,"key":"PCP00277","num":{"value":140.0},"rate":{"value":0.9150326797385621}},{"den":{"value":352.0},"doc_count":3,"key":"PCP00478",…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19906}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_SPC_2025

Файл: `queries/176_agg_stats_SPC_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1709,"key":"2025-01","s":{"avg":1.0538895224518887,"count":1403,"max":310.577,"min":-320.393,"sum":1478.607}},{"doc_count":1665,"key":"2025-02","s":{"avg":2.142086053412463,"count":1348,"max":378.646,"min":-299.525,"sum":2887.5319999999997}},{"doc_count":1671,"ke…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19906}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_SPD_2024

Файл: `queries/177_agg_rate_by_pcp_SPD_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":33.0},"doc_count":1,"key":"PCP00534","num":{"value":33.0},"rate":{"value":1.0}},{"den":{"value":100.0},"doc_count":1,"key":"PCP00373","num":{"value":99.0},"rate":{"value":0.99}},{"den":{"value":178.0},"doc_count":1,"key":"PCP00163","num":{"value":176.0},"rate":{…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19931}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_SPD_2024

Файл: `queries/178_agg_stats_SPD_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1628,"key":"2024-01","s":{"avg":0.10052600297176835,"count":1346,"max":351.834,"min":-343.741,"sum":135.3080000000002}},{"doc_count":1694,"key":"2024-02","s":{"avg":-1.5804254224834682,"count":1361,"max":318.935,"min":-337.191,"sum":-2150.9590000000003}},{"doc_co…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19931}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_PPC_2025

Файл: `queries/179_agg_rate_by_pcp_PPC_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":184.0},"doc_count":1,"key":"PCP00513","num":{"value":175.0},"rate":{"value":0.9510869565217391}},{"den":{"value":88.0},"doc_count":1,"key":"PCP00985","num":{"value":83.0},"rate":{"value":0.9431818181818182}},{"den":{"value":292.0},"doc_count":3,"key":"PCP00769",…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19902}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_PPC_2025

Файл: `queries/180_agg_stats_PPC_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1666,"key":"2025-01","s":{"avg":2.498392724573125,"count":1347,"max":339.14,"min":-286.823,"sum":3365.3349999999996}},{"doc_count":1655,"key":"2025-02","s":{"avg":-1.6212357784431135,"count":1336,"max":338.848,"min":-333.103,"sum":-2165.9709999999995}},{"doc_coun…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19902}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_OMW_2024

Файл: `queries/181_agg_rate_by_pcp_OMW_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":132.0},"doc_count":3,"key":"PCP00398","num":{"value":122.0},"rate":{"value":0.9242424242424242}},{"den":{"value":223.0},"doc_count":2,"key":"PCP00954","num":{"value":205.0},"rate":{"value":0.9192825112107623}},{"den":{"value":152.0},"doc_count":1,"key":"PCP00851…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19986}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_OMW_2024

Файл: `queries/182_agg_stats_OMW_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1626,"key":"2024-01","s":{"avg":-3.4487557959814525,"count":1294,"max":324.977,"min":-403.778,"sum":-4462.69}},{"doc_count":1685,"key":"2024-02","s":{"avg":0.3836978629329407,"count":1357,"max":361.887,"min":-303.108,"sum":520.6780000000006}},{"doc_count":1654,"k…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19986}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_TRC_2025

Файл: `queries/183_agg_rate_by_pcp_TRC_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":101.0},"doc_count":1,"key":"PCP00922","num":{"value":101.0},"rate":{"value":1.0}},{"den":{"value":175.0},"doc_count":1,"key":"PCP00779","num":{"value":171.0},"rate":{"value":0.9771428571428571}},{"den":{"value":137.0},"doc_count":1,"key":"PCP00670","num":{"value…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20190}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_TRC_2025

Файл: `queries/184_agg_stats_TRC_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1689,"key":"2025-01","s":{"avg":1.1149249070631975,"count":1345,"max":326.845,"min":-316.728,"sum":1499.5740000000005}},{"doc_count":1734,"key":"2025-02","s":{"avg":-4.298414511494253,"count":1392,"max":324.856,"min":-327.191,"sum":-5983.393000000001}},{"doc_coun…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20190}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_FUH_2024

Файл: `queries/185_agg_rate_by_pcp_FUH_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":125.0},"doc_count":1,"key":"PCP00273","num":{"value":119.0},"rate":{"value":0.952}},{"den":{"value":37.0},"doc_count":1,"key":"PCP00898","num":{"value":35.0},"rate":{"value":0.9459459459459459}},{"den":{"value":192.0},"doc_count":1,"key":"PCP00747","num":{"value…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19977}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_FUH_2024

Файл: `queries/186_agg_stats_FUH_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1688,"key":"2024-01","s":{"avg":1.0714028294862248,"count":1343,"max":299.648,"min":-367.342,"sum":1438.894}},{"doc_count":1634,"key":"2024-02","s":{"avg":1.1298009049773754,"count":1326,"max":390.836,"min":-336.628,"sum":1498.1159999999998}},{"doc_count":1691,"k…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19977}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_FUM_2025

Файл: `queries/187_agg_rate_by_pcp_FUM_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":146.0},"doc_count":2,"key":"PCP00625","num":{"value":132.0},"rate":{"value":0.9041095890410958}},{"den":{"value":20.0},"doc_count":1,"key":"PCP00132","num":{"value":18.0},"rate":{"value":0.9}},{"den":{"value":281.0},"doc_count":3,"key":"PCP00123","num":{"value":…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19961}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_FUM_2025

Файл: `queries/188_agg_stats_FUM_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1674,"key":"2025-01","s":{"avg":-2.1352132352941178,"count":1360,"max":361.732,"min":-313.543,"sum":-2903.8900000000003}},{"doc_count":1669,"key":"2025-02","s":{"avg":-2.9795495562130174,"count":1352,"max":322.083,"min":-312.727,"sum":-4028.3509999999997}},{"doc_…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19961}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_AAB_2024

Файл: `queries/189_agg_rate_by_pcp_AAB_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":114.0},"doc_count":1,"key":"PCP00362","num":{"value":114.0},"rate":{"value":1.0}},{"den":{"value":14.0},"doc_count":1,"key":"PCP00056","num":{"value":14.0},"rate":{"value":1.0}},{"den":{"value":144.0},"doc_count":1,"key":"PCP00798","num":{"value":143.0},"rate":{…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19956}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_AAB_2024

Файл: `queries/190_agg_stats_AAB_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1649,"key":"2024-01","s":{"avg":-1.5882518740629685,"count":1334,"max":320.205,"min":-373.18,"sum":-2118.728}},{"doc_count":1675,"key":"2024-02","s":{"avg":-1.495525849335303,"count":1354,"max":398.093,"min":-350.875,"sum":-2024.9420000000002}},{"doc_count":1653,…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":19956}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_rate_by_pcp_LBP_2025

Файл: `queries/191_agg_rate_by_pcp_LBP_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_pcp":{"buckets":[{"den":{"value":186.0},"doc_count":2,"key":"PCP01019","num":{"value":178.0},"rate":{"value":0.956989247311828}},{"den":{"value":44.0},"doc_count":1,"key":"PCP00924","num":{"value":42.0},"rate":{"value":0.9545454545454546}},{"den":{"value":321.0},"doc_count":3,"key":"PCP00376","…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20149}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_stats_LBP_2025

Файл: `queries/192_agg_stats_LBP_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_month":{"buckets":[{"doc_count":1643,"key":"2025-01","s":{"avg":-0.7056039453717755,"count":1318,"max":333.122,"min":-315.727,"sum":-929.9860000000001}},{"doc_count":1663,"key":"2025-02","s":{"avg":4.193565315315315,"count":1332,"max":316.267,"min":-355.339,"sum":5585.829}},{"doc_count":1668,"k…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":20149}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_extreme_paid_amount_2024

Файл: `queries/193_agg_extreme_paid_amount_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"cat":{"buckets":[{"doc_count":7996,"key":"DME","st":{"avg":48462.51301525763,"count":7996,"max":476310.0,"min":-1998.81,"sum":3.8750625407E8}},{"doc_count":7935,"key":"ER","st":{"avg":48535.915291745434,"count":7935,"max":473028.9,"min":-1995.52,"sum":3.8513248784000003E8}},{"doc_count":7919,"key"…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":80000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_extreme_paid_amount_2025

Файл: `queries/194_agg_extreme_paid_amount_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"cat":{"buckets":[{"doc_count":7923,"key":"DME","st":{"avg":1.2621481761958854E296,"count":7923,"max":1.0E300,"min":-111111.12,"sum":1.0E300}},{"doc_count":7959,"key":"ER","st":{"avg":48362.03788289986,"count":7959,"max":443150.66,"min":-1999.69,"sum":3.8491345951E8}},{"doc_count":7943,"key":"HH","…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":80000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_extreme_rate_2024

Файл: `queries/195_agg_extreme_rate_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"cat":{"buckets":[{"doc_count":7996,"key":"DME","st":{"avg":0.49656953476738364,"count":7996,"max":1.0,"min":0.0,"sum":3970.5699999999997}},{"doc_count":7935,"key":"ER","st":{"avg":0.5044398235664777,"count":7935,"max":1.0,"min":0.0,"sum":4002.73}},{"doc_count":7919,"key":"HH","st":{"avg":0.4976458…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":80000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_extreme_rate_2025

Файл: `queries/196_agg_extreme_rate_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"cat":{"buckets":[{"doc_count":7923,"key":"DME","st":{"avg":1.2621481761958854E296,"count":7923,"max":1.0E300,"min":-1.74,"sum":1.0E300}},{"doc_count":7959,"key":"ER","st":{"avg":0.496282196255811,"count":7959,"max":1.0,"min":0.0,"sum":3949.91}},{"doc_count":7943,"key":"HH","st":{"avg":0.5019526627…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":80000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_extreme_pmpm_2024

Файл: `queries/197_agg_extreme_pmpm_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"cat":{"buckets":[{"doc_count":7996,"key":"DME","st":{"avg":67.81743746873437,"count":7996,"max":24836.54,"min":-110.21,"sum":542268.23}},{"doc_count":7935,"key":"ER","st":{"avg":75.60493005671077,"count":7935,"max":76085.32,"min":-152.76,"sum":599925.12}},{"doc_count":7919,"key":"HH","st":{"avg":7…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":80000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_extreme_pmpm_2025

Файл: `queries/198_agg_extreme_pmpm_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"cat":{"buckets":[{"doc_count":7923,"key":"DME","st":{"avg":74.55880095923261,"count":7923,"max":41466.86,"min":-33.13,"sum":590729.38}},{"doc_count":7959,"key":"ER","st":{"avg":65.02260836788541,"count":7959,"max":24452.21,"min":-48.41,"sum":517514.94}},{"doc_count":7943,"key":"HH","st":{"avg":82.…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":80000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_extreme_allowed_amount_2024

Файл: `queries/199_agg_extreme_allowed_amount_2024.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"cat":{"buckets":[{"doc_count":7996,"key":"DME","st":{"avg":58188.08212606303,"count":7996,"max":571572.0,"min":-2398.57,"sum":4.6527190468E8}},{"doc_count":7935,"key":"ER","st":{"avg":58265.39986011342,"count":7935,"max":567634.68,"min":-2394.62,"sum":4.6233594789E8}},{"doc_count":7919,"key":"HH",…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":80000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_extreme_allowed_amount_2025

Файл: `queries/200_agg_extreme_allowed_amount_2025.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"cat":{"buckets":[{"doc_count":7923,"key":"DME","st":{"avg":56558.18097816483,"count":7923,"max":593409.48,"min":-2398.12,"sum":4.4811046789E8}},{"doc_count":7959,"key":"ER","st":{"avg":58071.34396783516,"count":7959,"max":531780.79,"min":-2399.63,"sum":4.6218982664E8}},{"doc_count":7943,"key":"HH"…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":80000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_owner_rank_0

Файл: `queries/207_agg_owner_rank_0.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"den":{"value":2663940.0},"doc_count":26667,"gap":{"value":1335242.0},"key":"DO_BIG","num":{"value":1328698.0}},{"den":{"value":1092161.0},"doc_count":10922,"gap":{"value":545690.0},"key":"DO_0001","num":{"value":546471.0}},{"den":{"value":907762.0},"doc_count":9136,"gap":{"…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":400000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### agg_owner_rank_1

Файл: `queries/208_agg_owner_rank_1.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"by_owner":{"buckets":[{"den":{"value":2650369.0},"doc_count":26667,"gap":{"value":1324095.0},"key":"DO_BIG","num":{"value":1326274.0}},{"den":{"value":1112934.0},"doc_count":11215,"gap":{"value":553493.0},"key":"DO_0001","num":{"value":559441.0}},{"den":{"value":909788.0},"doc_count":9093,"gap":{"…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"hedis_scorecard_2025","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2025","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2025]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":400000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### pit_BCS_2024

Файл: `queries/210_pit_BCS_2024.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"}],"type":"index_not_found_exception","reason":"no such index [hedis_sco`

### pit_CCS_2025

Файл: `queries/211_pit_CCS_2025.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"}],"type":"index_not_found_exception","reason":"no such index [hedis_sco`

### pit_COL_2024

Файл: `queries/212_pit_COL_2024.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"}],"type":"index_not_found_exception","reason":"no such index [hedis_sco`

### pit_CDC_2025

Файл: `queries/213_pit_CDC_2025.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"}],"type":"index_not_found_exception","reason":"no such index [hedis_sco`

### pit_CBP_2024

Файл: `queries/214_pit_CBP_2024.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"}],"type":"index_not_found_exception","reason":"no such index [hedis_sco`

### pit_AMM_2025

Файл: `queries/215_pit_AMM_2025.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"}],"type":"index_not_found_exception","reason":"no such index [hedis_sco`

### pit_ADD_2024

Файл: `queries/216_pit_ADD_2024.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"}],"type":"index_not_found_exception","reason":"no such index [hedis_sco`

### pit_W30_2025

Файл: `queries/217_pit_W30_2025.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"}],"type":"index_not_found_exception","reason":"no such index [hedis_sco`

### pit_WCV_2024

Файл: `queries/218_pit_WCV_2024.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"}],"type":"index_not_found_exception","reason":"no such index [hedis_sco`

### pit_IMA_2025

Файл: `queries/219_pit_IMA_2025.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"}],"type":"index_not_found_exception","reason":"no such index [hedis_sco`

### pit_full_0

Файл: `queries/220_pit_full_0.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [medical_expense_2024]","resource.type":"index_or_alias","resource.id":"medical_expense_2024","index_uuid":"_na_","index":"medical_expense_2024"}],"type":"index_not_found_exception","reason":"no such index [medical_e`

### pit_full_1

Файл: `queries/221_pit_full_1.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [medical_expense_2025]","resource.type":"index_or_alias","resource.id":"medical_expense_2025","index_uuid":"_na_","index":"medical_expense_2025"}],"type":"index_not_found_exception","reason":"no such index [medical_e`

### pit_full_2

Файл: `queries/222_pit_full_2.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [quality_operational_extended_2024]","resource.type":"index_or_alias","resource.id":"quality_operational_extended_2024","index_uuid":"_na_","index":"quality_operational_extended_2024"}],"type":"index_not_found_except`

### pit_full_3

Файл: `queries/223_pit_full_3.json`, различий: 0

Ошибка: `open pit: HTTP 404 <nil> {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [entities_search]","resource.type":"index_or_alias","resource.id":"entities_search","index_uuid":"_na_","index":"entities_search"}],"type":"index_not_found_exception","reason":"no such index [entities_search]","resou`

### scroll_CIS_2024

Файл: `queries/225_scroll_CIS_2024.json`, различий: 0

Ошибка: `HTTP 404: {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"}],"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"},"status":404}`

### scroll_SPC_2025

Файл: `queries/226_scroll_SPC_2025.json`, различий: 0

Ошибка: `HTTP 404: {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"}],"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"},"status":404}`

### scroll_SPD_2024

Файл: `queries/227_scroll_SPD_2024.json`, различий: 0

Ошибка: `HTTP 404: {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"}],"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"},"status":404}`

### scroll_PPC_2025

Файл: `queries/228_scroll_PPC_2025.json`, различий: 0

Ошибка: `HTTP 404: {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"}],"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"},"status":404}`

### scroll_OMW_2024

Файл: `queries/229_scroll_OMW_2024.json`, различий: 0

Ошибка: `HTTP 404: {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"}],"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"},"status":404}`

### scroll_TRC_2025

Файл: `queries/230_scroll_TRC_2025.json`, различий: 0

Ошибка: `HTTP 404: {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"}],"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"},"status":404}`

### scroll_FUH_2024

Файл: `queries/231_scroll_FUH_2024.json`, различий: 0

Ошибка: `HTTP 404: {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"}],"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"},"status":404}`

### scroll_FUM_2025

Файл: `queries/232_scroll_FUM_2025.json`, различий: 0

Ошибка: `HTTP 404: {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"}],"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"},"status":404}`

### scroll_AAB_2024

Файл: `queries/233_scroll_AAB_2024.json`, различий: 0

Ошибка: `HTTP 404: {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"}],"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2024]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2024","index_uuid":"_na_","index":"hedis_scorecard_2024"},"status":404}`

### scroll_LBP_2025

Файл: `queries/234_scroll_LBP_2025.json`, различий: 0

Ошибка: `HTTP 404: {"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"}],"type":"index_not_found_exception","reason":"no such index [hedis_scorecard_2025]","resource.type":"index_or_alias","resource.id":"hedis_scorecard_2025","index_uuid":"_na_","index":"hedis_scorecard_2025"},"status":404}`

### multi_owner_0

Файл: `queries/235_multi_owner_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0041884","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0003","doc_id":"hs24-0041884","pcp_id":"PCP00001","year":"2024"},"sort":["PCP00001","hs24-0041884"]},{"_id":"hs24-0164451","_index":"hedis_scorecard_2024_20240115083000","_score…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### multi_agg_0

Файл: `queries/236_multi_agg_0.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"idx":{"buckets":[{"doc_count":400000,"key":"hedis_scorecard_2024_20240115083000"},{"doc_count":400000,"key":"hedis_scorecard_2025_20250115083000"}],"doc_count_error_upper_bound":0,"sum_other_doc_count":0},"y":{"buckets":[{"c":{"value":4990},"doc_count":400000,"key":"2024"},{"c":{"value":4990},"doc…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":800000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### count_multi_0

Файл: `queries/237_count_multi_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.count:
  - golden: 159996
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.status:
  - golden: <absent>
  + actual: 404
```

### multi_owner_2

Файл: `queries/241_multi_owner_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0041884","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"DO_0003","doc_id":"hs24-0041884","pcp_id":"PCP00001","year":"2024"},"sort":["PCP00001","hs24-0041884"]},{"_id":"hs24-0164451","_index":"hedis_scorecard_2024_20240115083000","_score…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### multi_agg_2

Файл: `queries/242_multi_agg_2.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"idx":{"buckets":[{"doc_count":400000,"key":"hedis_scorecard_2024_20240115083000"},{"doc_count":80000,"key":"medical_expense_2024_20240115083000"}],"doc_count_error_upper_bound":0,"sum_other_doc_count":0},"y":{"buckets":[{"c":{"value":4990},"doc_count":480000,"key":"2024"}],"doc_count_error_upper_b…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":480000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### count_multi_2

Файл: `queries/243_count_multi_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.count:
  - golden: 95937
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.status:
  - golden: <absent>
  + actual: 404
```

### multi_owner_3

Файл: `queries/244_multi_owner_3.json`, различий: 2

```diff
$.hits.hits.length:
  - golden: 25
  + actual: 0
$.hits.total.value:
  - golden: 9597
  + actual: 0
```

### multi_agg_3

Файл: `queries/245_multi_agg_3.json`, различий: 3

```diff
$.aggregations.idx.buckets.length:
  - golden: 4
  + actual: 0
$.aggregations.y.buckets.length:
  - golden: 1
  + actual: 0
$.hits.total.value:
  - golden: 490300
  + actual: 0
```

### count_multi_3

Файл: `queries/246_count_multi_3.json`, различий: 1

```diff
$.count:
  - golden: 97952
  + actual: 0
```

### multi_owner_4

Файл: `queries/247_multi_owner_4.json`, различий: 2

```diff
$.hits.hits.length:
  - golden: 25
  + actual: 0
$.hits.total.value:
  - golden: 9675
  + actual: 0
```

### multi_agg_4

Файл: `queries/248_multi_agg_4.json`, различий: 3

```diff
$.aggregations.idx.buckets.length:
  - golden: 4
  + actual: 0
$.aggregations.y.buckets.length:
  - golden: 1
  + actual: 0
$.hits.total.value:
  - golden: 490300
  + actual: 0
```

### count_multi_4

Файл: `queries/249_count_multi_4.json`, различий: 1

```diff
$.count:
  - golden: 97994
  + actual: 0
```

### multi_owner_5

Файл: `queries/250_multi_owner_5.json`, различий: 44

```diff
$.hits.hits[18]._id:
  - golden: "qo25-000554"
  + actual: "me24-0018762"
$.hits.hits[18]._index:
  - golden: "quality_operational_extended_2025_20250115083000"
  + actual: "medical_expense_2024_20240115083000"
$.hits.hits[18]._source.doc_id:
  - golden: "qo25-000554"
  + actual: "me24-0018762"
$.hits.hits[18]._source.pcp_id:
  - golden: "PCP00028"
  + actual: "PCP00029"
$.hits.hits[18]._source.year:
  - golden: "2025"
  + actual: "2024"
$.hits.hits[18].sort[0]:
  - golden: "PCP00028"
  + actual: "PCP00029"
$.hits.hits[18].sort[1]:
  - golden: "qo25-000554"
  + actual: "me24-0018762"
$.hits.hits[19]._id:
  - golden: "me24-0018762"
  + actual: "me24-0023187"
$.hits.hits[19]._source.doc_id:
  - golden: "me24-0018762"
  + actual: "me24-0023187"
$.hits.hits[19]._source.pcp_id:
  - golden: "PCP00029"
  + actual: "PCP00030"
$.hits.hits[19].sort[0]:
  - golden: "PCP00029"
  + actual: "PCP00030"
$.hits.hits[19].sort[1]:
  - golden: "me24-0018762"
  + actual: "me24-0023187"
$.hits.hits[20]._id:
  - golden: "me24-0023187"
  + actual: "me24-0003187"
$.hits.hits[20]._source.doc_id:
  - golden: "me24-0023187"
  + actual: "me24-0003187"
$.hits.hits[20]._source.pcp_id:
  - golden: "PCP00030"
  + actual: "PCP00032"
$.hits.hits[20].sort[0]:
  - golden: "PCP00030"
  + actual: "PCP00032"
$.hits.hits[20].sort[1]:
  - golden: "me24-0023187"
  + actual: "me24-0003187"
$.hits.hits[21]._id:
  - golden: "me24-0003187"
  + actual: "me25-0072924"
$.hits.hits[21]._index:
  - golden: "medical_expense_2024_20240115083000"
  + actual: "medical_expense_2025_20250115083000"
$.hits.hits[21]._source.doc_id:
  - golden: "me24-0003187"
  + actual: "me25-0072924"
$.hits.hits[21]._source.pcp_id:
  - golden: "PCP00032"
  + actual: "PCP00033"
$.hits.hits[21]._source.year:
  - golden: "2024"
  + actual: "2025"
$.hits.hits[21].sort[0]:
  - golden: "PCP00032"
  + actual: "PCP00033"
$.hits.hits[21].sort[1]:
  - golden: "me24-0003187"
  + actual: "me25-0072924"
$.hits.hits[22]._id:
  - golden: "me25-0072924"
  + actual: "me24-0035306"
$.hits.hits[22]._index:
  - golden: "medical_expense_2025_20250115083000"
  + actual: "medical_expense_2024_20240115083000"
$.hits.hits[22]._source.doc_id:
  - golden: "me25-0072924"
  + actual: "me24-0035306"
$.hits.hits[22]._source.pcp_id:
  - golden: "PCP00033"
  + actual: "PCP00034"
$.hits.hits[22]._source.year:
  - golden: "2025"
  + actual: "2024"
$.hits.hits[22].sort[0]:
  - golden: "PCP00033"
  + actual: "PCP00034"
```

### multi_agg_5

Файл: `queries/251_multi_agg_5.json`, различий: 3

```diff
$.aggregations.idx.buckets.length:
  - golden: 4
  + actual: 3
$.aggregations.y.buckets[1].doc_count:
  - golden: 90000
  + actual: 80000
$.hits.total.value:
  - golden: 180000
  + actual: 170000
```

### count_multi_5

Файл: `queries/252_count_multi_5.json`, различий: 1

```diff
$.count:
  - golden: 35827
  + actual: 33810
```

### multi_owner_7

Файл: `queries/256_multi_owner_7.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002220","_index":"entities_search_20250301000000","_score":null,"_source":{"data_owner_id":"DO_0003","doc_id":"en-002220","pcp_id":"PCP00128","year":"2025"},"sort":["PCP00128","en-002220"]},{"_id":"en-002180","_index":"entities_search_20250301000000","_score":null,"_source":{"dat…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### multi_agg_7

Файл: `queries/257_multi_agg_7.json`, различий: 5

```diff
$status:
  - golden: 200
  + actual: 404
$.aggregations:
  - golden: {"idx":{"buckets":[{"doc_count":5000,"key":"entities_search_20250301000000"},{"doc_count":300,"key":"provider_polygon_shape_2024_20240115083000"},{"doc_count":300,"key":"provider_polygon_shape_2025_20250115083000"}],"doc_count_error_upper_bound":0,"sum_other_doc_count":0},"y":{"buckets":[{"c":{"valu…
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":5600}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### count_multi_7

Файл: `queries/258_count_multi_7.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.count:
  - golden: 1136
  + actual: <absent>
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_00

Файл: `queries/259_autocomplete_00.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000791","_index":"entities_search_20250301000000","_score":1.6299822,"_source":{"doc_id":"en-000791","entity_type":"group","name":"center care care"},"highlight":{"name":["\u003cb\u003ec\u003c/b\u003eenter \u003cb\u003ec\u003c/b\u003eare \u003cb\u003ec\u003c/b\u003eare"]},"sort":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_01

Файл: `queries/260_autocomplete_01.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004571","_index":"entities_search_20250301000000","_score":4.044962,"_source":{"doc_id":"en-004571","entity_type":"group","name":"clinic clinic"},"highlight":{"name":["\u003cb\u003ecl\u003c/b\u003einic \u003cb\u003ecl\u003c/b\u003einic"]},"sort":[4.044962,51.0,"en-004571"]},{"_id…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_02

Файл: `queries/261_autocomplete_02.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004571","_index":"entities_search_20250301000000","_score":9.775326,"_source":{"doc_id":"en-004571","entity_type":"group","name":"clinic clinic"},"highlight":{"name":["\u003cb\u003eclini\u003c/b\u003ec \u003cb\u003eclini\u003c/b\u003ec"]},"sort":[9.775326,51.0,"en-004571"]},{"_id…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_03

Файл: `queries/262_autocomplete_03.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000288","_index":"entities_search_20250301000000","_score":11.409813,"_source":{"doc_id":"en-000288","entity_type":"facility","name":"detección clínica clínica"},"highlight":{"name":["detección \u003cb\u003eclínica\u003c/b\u003e \u003cb\u003eclínica\u003c/b\u003e"]},"sort":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_04

Файл: `queries/263_autocomplete_04.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003199","_index":"entities_search_20250301000000","_score":8.34706,"_source":{"doc_id":"en-003199","entity_type":"group","name":"patient patient care blood"},"highlight":{"name":["\u003cb\u003epatie\u003c/b\u003ent \u003cb\u003epatie\u003c/b\u003ent care blood"]},"sort":[8.34706,…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_05

Файл: `queries/264_autocomplete_05.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_06

Файл: `queries/265_autocomplete_06.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000751","_index":"entities_search_20250301000000","_score":7.604714,"_source":{"doc_id":"en-000751","entity_type":"payer","name":"care cardiology"},"highlight":{"name":["\u003cb\u003ecare\u003c/b\u003e \u003cb\u003ecardi\u003c/b\u003eology"]},"sort":[7.604714,87.0,"en-000751"]},{…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_07

Файл: `queries/266_autocomplete_07.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004467","_index":"entities_search_20250301000000","_score":11.396641,"_source":{"doc_id":"en-004467","entity_type":"pcp","name":"cardiology cardiology"},"highlight":{"name":["\u003cb\u003ecardiology\u003c/b\u003e \u003cb\u003ecardiology\u003c/b\u003e"]},"sort":[11.396641,95.0,"en…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_08

Файл: `queries/267_autocomplete_08.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002056","_index":"entities_search_20250301000000","_score":7.658778,"_source":{"doc_id":"en-002056","entity_type":"group","name":"vaccination vaccination measure"},"highlight":{"name":["\u003cb\u003evacci\u003c/b\u003enation \u003cb\u003evacci\u003c/b\u003enation measure"]},"sort…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_09

Файл: `queries/268_autocomplete_09.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003684","_index":"entities_search_20250301000000","_score":3.7866983,"_source":{"doc_id":"en-003684","entity_type":"payer","name":"emergency emergency"},"highlight":{"name":["\u003cb\u003eemerg\u003c/b\u003eency \u003cb\u003eemerg\u003c/b\u003eency"]},"sort":[3.7866983,98.0,"en-0…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_10

Файл: `queries/269_autocomplete_10.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000184","_index":"entities_search_20250301000000","_score":13.302864,"_source":{"doc_id":"en-000184","entity_type":"pcp","name":"контроль клиника врач"},"highlight":{"name":["контроль \u003cb\u003eклин\u003c/b\u003eика врач"]},"sort":[13.3028…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_11

Файл: `queries/270_autocomplete_11.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002846","_index":"entities_search_20250301000000","_score":21.640627,"_source":{"doc_id":"en-002846","entity_type":"data_owner","name":"кровь пациент"},"highlight":{"name":["кровь \u003cb\u003eпациент\u003c/b\u003e"]},"sort":[21.640627,63.0,"en-002846"]},{…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_12

Файл: `queries/271_autocomplete_12.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004789","_index":"entities_search_20250301000000","_score":14.834656,"_source":{"doc_id":"en-004789","entity_type":"pcp","name":"диабет контроль пациент"},"highlight":{"name":["\u003cb\u003eдиабе\u003c/b\u003eт контроль пациент"]},"sort":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_13

Файл: `queries/272_autocomplete_13.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003510","_index":"entities_search_20250301000000","_score":8.567646,"_source":{"doc_id":"en-003510","entity_type":"group","name":"病院 地域"},"highlight":{"name":["\u003cb\u003e病\u003c/b\u003e院 地域"]},"sort":[8.567646,99.0,"en-003510"]},{"_id":"en-001197","_index":"ent…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_14

Файл: `queries/273_autocomplete_14.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_15

Файл: `queries/274_autocomplete_15.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_16

Файл: `queries/275_autocomplete_16.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000594","_index":"entities_search_20250301000000","_score":8.065603,"_source":{"doc_id":"en-000594","entity_type":"pcp","name":"일차 환자 병원 품질"},"highlight":{"name":["일차 환자 \u003cb\u003e병원\u003c/b\u003e 품질"]},"sort":[8.065603,11.0,"en-000594"]},{"_id"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_17

Файл: `queries/276_autocomplete_17.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004064","_index":"entities_search_20250301000000","_score":8.983987,"_source":{"doc_id":"en-004064","entity_type":"payer","name":"건강 환자"},"highlight":{"name":["건강 \u003cb\u003e환\u003c/b\u003e자"]},"sort":[8.983987,58.0,"en-004064"]},{"_id":"en-004763","_index":"ent…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_18

Файл: `queries/277_autocomplete_18.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003393","_index":"entities_search_20250301000000","_score":18.323704,"_source":{"doc_id":"en-003393","entity_type":"pcp","name":"مركز عيادة"},"highlight":{"name":["مركز \u003cb\u003eعيادة\u003c/b\u003e"]},"sort":[18.323704,90.0,"en-003393"]},{"_id":"en-001165","…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_19

Файл: `queries/278_autocomplete_19.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_20

Файл: `queries/279_autocomplete_20.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_21

Файл: `queries/280_autocomplete_21.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_22

Файл: `queries/281_autocomplete_22.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003278","_index":"entities_search_20250301000000","_score":17.047066,"_source":{"doc_id":"en-003278","entity_type":"group","name":"Klinik दौरा"},"highlight":{"name":["\u003cb\u003eKlini\u003c/b\u003ek दौरा"]},"sort":[17.047066,92.0,"en-003278"]},{"_id":"en-000713"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_23

Файл: `queries/282_autocomplete_23.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003836","_index":"entities_search_20250301000000","_score":14.87908,"_source":{"doc_id":"en-003836","entity_type":"facility","name":"jährlich Größe"},"highlight":{"name":["jährlich \u003cb\u003eGröße\u003c/b\u003e"]},"sort":[14.87908,55.0,"en-003836"]},{"_id":"en-002042","_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_24

Файл: `queries/283_autocomplete_24.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004571","_index":"entities_search_20250301000000","_score":9.303413,"_source":{"doc_id":"en-004571","entity_type":"group","name":"clinic clinic"},"highlight":{"name":["\u003cb\u003eclinic\u003c/b\u003e \u003cb\u003eclinic\u003c/b\u003e"]},"sort":[9.303413,51.0,"en-004571"]},{"_id…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_25

Файл: `queries/284_autocomplete_25.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004309","_index":"entities_search_20250301000000","_score":7.4070826,"_source":{"doc_id":"en-004309","entity_type":"payer","name":"sağlık sağlık bölgesel"},"highlight":{"name":["\u003cb\u003esağ\u003c/b\u003elık \u003cb\u003esağ\u003c/b\u003elık bölgesel"]},"sort":[7.40…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_26

Файл: `queries/285_autocomplete_26.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_27

Файл: `queries/286_autocomplete_27.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000007","_index":"entities_search_20250301000000","_score":19.298035,"_source":{"doc_id":"en-000007","entity_type":"group","name":"emoji 🏥💉🩺 health 👩‍⚕️ care"},"highlight":{"name":["\u003cb\u003eemoji\u003c/b\u003e 🏥💉🩺 health 👩‍⚕️ care"]},"sort…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_28

Файл: `queries/287_autocomplete_28.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000011","_index":"entities_search_20250301000000","_score":4.8913865,"_source":{"doc_id":"en-000011","entity_type":"pcp","name":"café naïve résumé"},"highlight":{"name":["\u003cb\u003ecafé\u003c/b\u003e naïve résumé"]},"sort":[4.8913865,69.0,"en-000011"]},{"_id":"en-00067…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_29

Файл: `queries/288_autocomplete_29.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000011","_index":"entities_search_20250301000000","_score":9.263057,"_source":{"doc_id":"en-000011","entity_type":"pcp","name":"café naïve résumé"},"highlight":{"name":["\u003cb\u003ecafé\u003c/b\u003e naïve résumé"]},"sort":[9.263057,69.0,"en-000011"]}],"max_score":null,…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_30

Файл: `queries/289_autocomplete_30.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000006","_index":"entities_search_20250301000000","_score":9.011038,"_source":{"doc_id":"en-000006","entity_type":"group","name":"100% *wild?card* [brackets] {braces} (parens) ~tilde ^caret"},"highlight":{"name":["\u003cb\u003e100\u003c/b\u003e% *wild?card* [brackets] {braces} (p…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_31

Файл: `queries/290_autocomplete_31.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000012","_index":"entities_search_20250301000000","_score":12.939302,"_source":{"doc_id":"en-000012","entity_type":"payer","name":"​zero​width"},"highlight":{"name":["​\u003cb\u003ezero\u003c/b\u003e​width"]},"sort":[12.939302,64.0,"en-000012"]},{"_id":"en-004006","_index…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_32

Файл: `queries/291_autocomplete_32.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_33

Файл: `queries/292_autocomplete_33.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### autocomplete_34

Файл: `queries/293_autocomplete_34.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000006","_index":"entities_search_20250301000000","_score":5.6290245,"_source":{"doc_id":"en-000006","entity_type":"group","name":"100% *wild?card* [brackets] {braces} (parens) ~tilde ^caret"},"highlight":{"name":["\u003cb\u003e10\u003c/b\u003e0% *wild?card* [brackets] {braces} (…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_00

Файл: `queries/294_report_sayt_00.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000086","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000086","metric_name":"ER visits vaccination vaccination"},"sort":[1.0,9.0,"rm-000086"]},{"_id":"rm-000176","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_00

Файл: `queries/295_report_syn_00.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000187","_index":"report_metrics_index_20250301000000","_score":5.6632195,"_source":{"description":"ED utilization — visit diabetes pediatric care emergency room","doc_id":"rm-000187"},"highlight":{"description":["\u003cem\u003eED\u003c/em\u003e utilization — visit diabetes p…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_01

Файл: `queries/296_report_sayt_01.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000152","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000152","metric_name":"emergency room cost visit adherence"},"sort":[1.0,9.0,"rm-000152"]},{"_id":"rm-000155","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_01

Файл: `queries/297_report_syn_01.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-002257","_index":"report_metrics_index_20250301000000","_score":2.2520125,"_source":{"description":"emergency room cost — clinic emergency measure emergency physician outcome","doc_id":"rm-002257"},"highlight":{"description":["\u003cem\u003eemergency\u003c/em\u003e room cost �…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_02

Файл: `queries/298_report_sayt_02.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001773","_index":"report_metrics_index_20250301000000","_score":4.99914,"_source":{"doc_id":"rm-001773","metric_name":"emergency room cost emergency"},"highlight":{"metric_name":["\u003cem\u003eemergency\u003c/em\u003e room cost \u003cem\u003eemergency\u003c/em\u003e"]},"sort":[4…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_02

Файл: `queries/299_report_syn_02.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-002257","_index":"report_metrics_index_20250301000000","_score":2.2520125,"_source":{"description":"emergency room cost — clinic emergency measure emergency physician outcome","doc_id":"rm-002257"},"highlight":{"description":["\u003cem\u003eemergency\u003c/em\u003e room cost �…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_03

Файл: `queries/300_report_sayt_03.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000166","_index":"report_metrics_index_20250301000000","_score":4.0853863,"_source":{"doc_id":"rm-000166","metric_name":"ED utilization visit"},"highlight":{"metric_name":["\u003cem\u003eED\u003c/em\u003e utilization visit"]},"sort":[4.0853863,7.0,"rm-000166"]},{"_id":"rm-001619"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_03

Файл: `queries/301_report_syn_03.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000187","_index":"report_metrics_index_20250301000000","_score":5.6632195,"_source":{"description":"ED utilization — visit diabetes pediatric care emergency room","doc_id":"rm-000187"},"highlight":{"description":["\u003cem\u003eED\u003c/em\u003e utilization — visit diabetes p…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_04

Файл: `queries/302_report_sayt_04.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000153","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000153","metric_name":"PCP visit rate wellness provider"},"sort":[1.0,9.0,"rm-000153"]},{"_id":"rm-000160","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_04

Файл: `queries/303_report_syn_04.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001620","_index":"report_metrics_index_20250301000000","_score":8.423713,"_source":{"description":"primary care physician panel — pressure care primary care provider wellness","doc_id":"rm-001620"},"highlight":{"description":["\u003cem\u003eprimary care physician\u003c/em\u003e…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_05

Файл: `queries/304_report_sayt_05.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001925","_index":"report_metrics_index_20250301000000","_score":4.846157,"_source":{"doc_id":"rm-001925","metric_name":"primary care physician panel primary"},"highlight":{"metric_name":["\u003cem\u003eprimary\u003c/em\u003e care physician panel \u003cem\u003eprimary\u003c/em\u00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_05

Файл: `queries/305_report_syn_05.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001620","_index":"report_metrics_index_20250301000000","_score":4.103322,"_source":{"description":"primary care physician panel — pressure care primary care provider wellness","doc_id":"rm-001620"},"highlight":{"description":["\u003cem\u003eprimary\u003c/em\u003e \u003cem\u003e…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_06

Файл: `queries/306_report_sayt_06.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000132","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000132","metric_name":"hemoglobin a1c testing provider"},"sort":[1.0,9.0,"rm-000132"]},{"_id":"rm-000200","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"r…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_06

Файл: `queries/307_report_syn_06.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000039","_index":"report_metrics_index_20250301000000","_score":8.419622,"_source":{"description":"hemoglobin a1c testing — clinic primary emergency measure clinic control","doc_id":"rm-000039"},"highlight":{"description":["\u003cem\u003ehemoglobin a1c\u003c/em\u003e testing �…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_07

Файл: `queries/308_report_sayt_07.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000313","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000313","metric_name":"HbA1c control center"},"sort":[1.0,9.0,"rm-000313"]},{"_id":"rm-000399","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000399","…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_07

Файл: `queries/309_report_syn_07.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000039","_index":"report_metrics_index_20250301000000","_score":8.419622,"_source":{"description":"hemoglobin a1c testing — clinic primary emergency measure clinic control","doc_id":"rm-000039"},"highlight":{"description":["\u003cem\u003ehemoglobin a1c\u003c/em\u003e testing �…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_08

Файл: `queries/310_report_sayt_08.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000132","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000132","metric_name":"hemoglobin a1c testing provider"},"sort":[1.0,9.0,"rm-000132"]},{"_id":"rm-000200","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"r…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_08

Файл: `queries/311_report_syn_08.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000039","_index":"report_metrics_index_20250301000000","_score":2.806541,"_source":{"description":"hemoglobin a1c testing — clinic primary emergency measure clinic control","doc_id":"rm-000039"},"highlight":{"description":["\u003cem\u003ehemoglobin\u003c/em\u003e a1c testing �…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_09

Файл: `queries/312_report_sayt_09.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000078","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000078","metric_name":"BP screening patient"},"sort":[1.0,9.0,"rm-000078"]},{"_id":"rm-000139","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000139","…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_09

Файл: `queries/313_report_syn_09.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-002802","_index":"report_metrics_index_20250301000000","_score":5.6489644,"_source":{"description":"BP screening — blood pressure pediatric followup emergency physician","doc_id":"rm-002802"},"highlight":{"description":["\u003cem\u003eBP\u003c/em\u003e screening — \u003cem\u0…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_10

Файл: `queries/314_report_sayt_10.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001260","_index":"report_metrics_index_20250301000000","_score":4.999959,"_source":{"doc_id":"rm-001260","metric_name":"blood pressure control blood"},"highlight":{"metric_name":["\u003cem\u003eblood\u003c/em\u003e pressure control \u003cem\u003eblood\u003c/em\u003e"]},"sort":[4.…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_10

Файл: `queries/315_report_syn_10.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-002230","_index":"report_metrics_index_20250301000000","_score":2.3275688,"_source":{"description":"HbA1c control — blood center center blood care blood","doc_id":"rm-002230"},"highlight":{"description":["HbA1c control — \u003cem\u003eblood\u003c/em\u003e center center \u003c…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_11

Файл: `queries/316_report_sayt_11.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000105","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000105","metric_name":"Rx adherence measure"},"sort":[1.0,9.0,"rm-000105"]},{"_id":"rm-000167","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000167","…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_11

Файл: `queries/317_report_syn_11.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000204","_index":"report_metrics_index_20250301000000","_score":2.2202234,"_source":{"description":"ED utilization — medication provider cancer medication health medication","doc_id":"rm-000204"},"highlight":{"description":["\u003cem\u003emedication\u003c/em\u003e"]},"sort":[2.…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_12

Файл: `queries/318_report_sayt_12.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_12

Файл: `queries/319_report_syn_12.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000204","_index":"report_metrics_index_20250301000000","_score":2.2202234,"_source":{"description":"ED utilization — medication provider cancer medication health medication","doc_id":"rm-000204"},"highlight":{"description":["\u003cem\u003emedication\u003c/em\u003e"]},"sort":[2.…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_13

Файл: `queries/320_report_sayt_13.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000032","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000032","metric_name":"PMPM total cost pediatric visit"},"sort":[1.0,1.0E300,"rm-000032"]},{"_id":"rm-000060","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_13

Файл: `queries/321_report_syn_13.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000010","_index":"report_metrics_index_20250301000000","_score":10.218328,"_source":{"description":"per member per month spend — measure followup followup physician control clinic","doc_id":"rm-000010"},"highlight":{"description":["\u003cem\u003eper member per month\u003c/em\u0…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_14

Файл: `queries/322_report_sayt_14.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000856","_index":"report_metrics_index_20250301000000","_score":5.489952,"_source":{"doc_id":"rm-000856","metric_name":"per member per month spend center"},"highlight":{"metric_name":["\u003cem\u003eper\u003c/em\u003e member \u003cem\u003eper\u003c/em\u003e month spend center"]},…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_14

Файл: `queries/323_report_syn_14.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000010","_index":"report_metrics_index_20250301000000","_score":6.1739445,"_source":{"description":"per member per month spend — measure followup followup physician control clinic","doc_id":"rm-000010"},"highlight":{"description":["\u003cem\u003eper\u003c/em\u003e \u003cem\u003…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_15

Файл: `queries/324_report_sayt_15.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000126","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000126","metric_name":"readmission rate annual"},"sort":[1.0,9.0,"rm-000126"]},{"_id":"rm-000440","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000440…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_15

Файл: `queries/325_report_syn_15.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_16

Файл: `queries/326_report_sayt_16.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000917","_index":"report_metrics_index_20250301000000","_score":4.9441075,"_source":{"doc_id":"rm-000917","metric_name":"medication fill rate medication"},"highlight":{"metric_name":["\u003cem\u003emedication\u003c/em\u003e fill rate \u003cem\u003emedication\u003c/em\u003e"]},"so…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_16

Файл: `queries/327_report_syn_16.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000204","_index":"report_metrics_index_20250301000000","_score":2.2202234,"_source":{"description":"ED utilization — medication provider cancer medication health medication","doc_id":"rm-000204"},"highlight":{"description":["\u003cem\u003emedication\u003c/em\u003e"]},"sort":[2.…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_17

Файл: `queries/328_report_sayt_17.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000007","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000007","metric_name":"emoji 🏥💉🩺 health 👩‍⚕️ care"},"sort":[1.0,8.0,"rm-000007"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_17

Файл: `queries/329_report_syn_17.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_18

Файл: `queries/330_report_sayt_18.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000003","_index":"report_metrics_index_20250301000000","_score":1.0,"_source":{"doc_id":"rm-000003","metric_name":"O'Brien \u0026 Sons \u003cclinic\u003e \"quoted\""},"sort":[1.0,0.0,"rm-000003"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_18

Файл: `queries/331_report_syn_18.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_sayt_19

Файл: `queries/332_report_sayt_19.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### report_syn_19

Файл: `queries/333_report_syn_19.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_point_box0

Файл: `queries/334_geo_point_box0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2024]","resource.id":"provider_polygon_shape_2024","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg24-00091","_index":"provider_polygon_shape_2024_20240115083000","_score":null,"_source":{"centroid":{"lat":45.08231,"lon":-102.50516},"doc_id":"pg24-00091","region_id":"R00091"},"sort":[0.003295,"pg24-00091"]},{"_id":"pg24-00095","_index":"provider_polygon_shape_2024_2024011508300…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_shape_box0

Файл: `queries/335_geo_shape_box0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2024]","resource.id":"provider_polygon_shape_2024","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg24-00000","_index":"provider_polygon_shape_2024_20240115083000","_score":null,"_source":{"doc_id":"pg24-00000","region_id":"R00000"},"sort":["R00000","pg24-00000"]},{"_id":"pg24-00004","_index":"provider_polygon_shape_2024_20240115083000","_score":null,"_source":{"doc_id":"pg24-00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_point_box1

Файл: `queries/336_geo_point_box1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2025]","resource.id":"provider_polygon_shape_2025","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg25-00289","_index":"provider_polygon_shape_2025_20250115083000","_score":null,"_source":{"centroid":{"lat":41.0317,"lon":-102.92549},"doc_id":"pg25-00289","region_id":"R00289"},"sort":[0.005944,"pg25-00289"]},{"_id":"pg25-00039","_index":"provider_polygon_shape_2025_20250115083000…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_shape_box1

Файл: `queries/337_geo_shape_box1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2025]","resource.id":"provider_polygon_shape_2025","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg25-00004","_index":"provider_polygon_shape_2025_20250115083000","_score":null,"_source":{"doc_id":"pg25-00004","region_id":"R00004"},"sort":["R00004","pg25-00004"]},{"_id":"pg25-00005","_index":"provider_polygon_shape_2025_20250115083000","_score":null,"_source":{"doc_id":"pg25-00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_point_box3

Файл: `queries/340_geo_point_box3.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2024]","resource.id":"provider_polygon_shape_2024","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg24-00001","_index":"provider_polygon_shape_2024_20240115083000","_score":null,"_source":{"centroid":{"lat":89.9,"lon":179.9},"doc_id":"pg24-00001","region_id":"R00001"},"sort":[0.011535,"pg24-00001"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_shape_box3

Файл: `queries/341_geo_shape_box3.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2024]","resource.id":"provider_polygon_shape_2024","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg24-00001","_index":"provider_polygon_shape_2024_20240115083000","_score":null,"_source":{"doc_id":"pg24-00001","region_id":"R00001"},"sort":["R00001","pg24-00001"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_point_box4

Файл: `queries/342_geo_point_box4.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2025]","resource.id":"provider_polygon_shape_2025","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg25-00003","_index":"provider_polygon_shape_2025_20250115083000","_score":null,"_source":{"centroid":{"lat":0,"lon":0},"doc_id":"pg25-00003","region_id":"R00003"},"sort":[0.0722,"pg25-00003"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_shape_box4

Файл: `queries/343_geo_shape_box4.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2025]","resource.id":"provider_polygon_shape_2025","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg25-00003","_index":"provider_polygon_shape_2025_20250115083000","_score":null,"_source":{"doc_id":"pg25-00003","region_id":"R00003"},"sort":["R00003","pg25-00003"]}],"max_score":null,"total":{"relation":"eq","value":1}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_point_box6

Файл: `queries/346_geo_point_box6.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2024]","resource.id":"provider_polygon_shape_2024","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg24-00073","_index":"provider_polygon_shape_2024_20240115083000","_score":null,"_source":{"centroid":{"lat":31.91859,"lon":-83.14768},"doc_id":"pg24-00073","region_id":"R00073"},"sort":[0.005417,"pg24-00073"]},{"_id":"pg24-00052","_index":"provider_polygon_shape_2024_20240115083000…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_shape_box6

Файл: `queries/347_geo_shape_box6.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2024]","resource.id":"provider_polygon_shape_2024","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2024","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg24-00007","_index":"provider_polygon_shape_2024_20240115083000","_score":null,"_source":{"doc_id":"pg24-00007","region_id":"R00007"},"sort":["R00007","pg24-00007"]},{"_id":"pg24-00026","_index":"provider_polygon_shape_2024_20240115083000","_score":null,"_source":{"doc_id":"pg24-00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_point_box7

Файл: `queries/348_geo_point_box7.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2025]","resource.id":"provider_polygon_shape_2025","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg25-00136","_index":"provider_polygon_shape_2025_20250115083000","_score":null,"_source":{"centroid":{"lat":46.12655,"lon":-120.23043},"doc_id":"pg25-00136","region_id":"R00136"},"sort":[0.040562,"pg25-00136"]},{"_id":"pg25-00071","_index":"provider_polygon_shape_2025_2025011508300…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### geo_shape_box7

Файл: `queries/349_geo_shape_box7.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_polygon_shape_2025]","resource.id":"provider_polygon_shape_2025","resource.type":"index_or_alias","root_cause":[{"index":"provider_polygon_shape_2025","index_uuid":"_na_","reason":"no such index [provider_po…
$.hits:
  - golden: {"hits":[{"_id":"pg25-00071","_index":"provider_polygon_shape_2025_20250115083000","_score":null,"_source":{"doc_id":"pg25-00071","region_id":"R00071"},"sort":["R00071","pg25-00071"]},{"_id":"pg25-00136","_index":"provider_polygon_shape_2025_20250115083000","_score":null,"_source":{"doc_id":"pg25-00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_en_match_0

Файл: `queries/352_ml_en_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0112899","_index":"hedis_scorecard_2024_20240115083000","_score":2.7911015,"_source":{"desc_en":"clinic clinic patient clinic","doc_id":"hs24-0112899"},"highlight":{"desc_en":["\u003cem\u003eclinic\u003c/em\u003e \u003cem\u003eclinic\u003c/em\u003e patient \u003cem\u003eclinic\…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_en_phrase_0

Файл: `queries/353_ml_en_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0008757","_index":"hedis_scorecard_2024_20240115083000","_score":4.188368,"_source":{"desc_en":"clinic patient care","doc_id":"hs24-0008757"},"sort":[4.188368,"hs24-0008757"]},{"_id":"hs24-0024404","_index":"hedis_scorecard_2024_20240115083000","_score":4.188368,"_source":{"des…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_en_match_1

Файл: `queries/354_ml_en_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002093","_index":"entities_search_20250301000000","_score":2.5982513,"_source":{"desc_en":"visit measure physician screening screening screening pressure","doc_id":"en-002093"},"highlight":{"desc_en":["visit measure physician \u003cem\u003escreening\u003c/em\u003e \u003cem\u003es…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_en_phrase_1

Файл: `queries/355_ml_en_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-001396","_index":"entities_search_20250301000000","_score":3.540842,"_source":{"desc_en":"annual screening diabetes screening blood wellness clinic primary","doc_id":"en-001396"},"sort":[3.540842,"en-001396"]},{"_id":"en-001847","_index":"entities_search_20250301000000","_score":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_en_match_2

Файл: `queries/356_ml_en_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000730","_index":"report_metrics_index_20250301000000","_score":3.0842533,"_source":{"desc_en":"annual emergency pressure outcome care annual","doc_id":"rm-000730"},"highlight":{"desc_en":["\u003cem\u003eannual\u003c/em\u003e emergency pressure outcome care \u003cem\u003eannual\u…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_en_phrase_2

Файл: `queries/357_ml_en_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-002861","_index":"report_metrics_index_20250301000000","_score":5.1198707,"_source":{"desc_en":"pressure annual visit","doc_id":"rm-002861"},"sort":[5.1198707,"rm-002861"]},{"_id":"rm-000477","_index":"report_metrics_index_20250301000000","_score":2.9320455,"_source":{"desc_en":"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_en_icu

Файл: `queries/358_ml_en_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003067","_index":"entities_search_20250301000000","_score":4.585451,"_source":{"doc_id":"en-003067"},"sort":[4.585451,"en-003067"]},{"_id":"en-004977","_index":"entities_search_20250301000000","_score":4.4345765,"_source":{"doc_id":"en-004977"},"sort":[4.4345765,"en-004977"]},{"_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ru_match_0

Файл: `queries/360_ml_ru_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0006231","_index":"hedis_scorecard_2024_20240115083000","_score":2.7733188,"_source":{"desc_ru":"контроль контроль вакцинация контроль","doc_id":"hs24-0006231"},"highlight":{"desc_ru":["\u003cem\u003eконтроль\u003c/em\u003e \u003cem\u00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ru_phrase_0

Файл: `queries/361_ml_ru_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0054744","_index":"hedis_scorecard_2024_20240115083000","_score":4.1806345,"_source":{"desc_ru":"контроль кровь кровь","doc_id":"hs24-0054744"},"sort":[4.1806345,"hs24-0054744"]},{"_id":"hs24-0059487","_index":"hedis_scorecard_2024_20240115083000","_score":4.1…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ru_match_1

Файл: `queries/362_ml_ru_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003699","_index":"entities_search_20250301000000","_score":2.413073,"_source":{"desc_ru":"клиника детский поставщик качество приёмный качество первичная","doc_id":"en-003699"},"highlight":{"desc_ru":["клиника детс…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ru_phrase_1

Файл: `queries/363_ml_ru_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003612","_index":"entities_search_20250301000000","_score":3.793896,"_source":{"desc_ru":"качество показатель контроль скрининг кардиология","doc_id":"en-003612"},"sort":[3.793896,"en-003612"]},{"_id":"en-000549","_index":"entities_sea…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ru_match_2

Файл: `queries/364_ml_ru_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000565","_index":"report_metrics_index_20250301000000","_score":2.2475014,"_source":{"desc_ru":"региональный пациент онкология наблюдение","doc_id":"rm-000565"},"highlight":{"desc_ru":["\u003cem\u003eрегиональный\u003c/em\u003e п…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ru_phrase_2

Файл: `queries/365_ml_ru_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001821","_index":"report_metrics_index_20250301000000","_score":2.8825412,"_source":{"desc_ru":"пациент региональный здоровье наблюдение диабет онкология кардиология первичная помощь","doc_id":"rm-00182…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ru_icu

Файл: `queries/366_ml_ru_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000083","_index":"entities_search_20250301000000","_score":3.9320924,"_source":{"doc_id":"en-000083"},"sort":[3.9320924,"en-000083"]},{"_id":"en-001357","_index":"entities_search_20250301000000","_score":3.834181,"_source":{"doc_id":"en-001357"},"sort":[3.834181,"en-001357"]},{"_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_zh_match_0

Файл: `queries/368_ml_zh_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0006641","_index":"hedis_scorecard_2024_20240115083000","_score":2.8746386,"_source":{"desc_zh":"疫苗 结果 结果 结果","doc_id":"hs24-0006641"},"highlight":{"desc_zh":["疫苗 \u003cem\u003e结果\u003c/em\u003e \u003cem\u003e结果\u003c/em\u003e \u003cem\u003e结果\u0…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_zh_phrase_0

Файл: `queries/369_ml_zh_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0016906","_index":"hedis_scorecard_2024_20240115083000","_score":4.339587,"_source":{"desc_zh":"年度 结果 网络","doc_id":"hs24-0016906"},"sort":[4.339587,"hs24-0016906"]},{"_id":"hs24-0037040","_index":"hedis_scorecard_2024_20240115083000","_score":4.339587,"_source":{"de…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_zh_match_1

Файл: `queries/370_ml_zh_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002729","_index":"entities_search_20250301000000","_score":2.478108,"_source":{"desc_zh":"控制 医生 中心 初级 中心","doc_id":"en-002729"},"highlight":{"desc_zh":["控制 医生 \u003cem\u003e中心\u003c/em\u003e 初级 \u003cem\u003e中心\u003c/em\u003e"]},"sort":[2.4…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_zh_phrase_1

Файл: `queries/371_ml_zh_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002310","_index":"entities_search_20250301000000","_score":3.6386616,"_source":{"desc_zh":"护理接种中心急诊医生","doc_id":"en-002310"},"sort":[3.6386616,"en-002310"]},{"_id":"en-003311","_index":"entities_search_20250301000000","_score":3.6386616,"_source":{"desc_zh":"�…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_zh_match_2

Файл: `queries/372_ml_zh_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000706","_index":"report_metrics_index_20250301000000","_score":2.4371285,"_source":{"desc_zh":"随访 筛查 儿科 儿科 随访","doc_id":"rm-000706"},"highlight":{"desc_zh":["\u003cem\u003e随访\u003c/em\u003e 筛查 儿科 儿科 \u003cem\u003e随访\u003c/em\u003e"]},"sort…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_zh_phrase_2

Файл: `queries/373_ml_zh_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001403","_index":"report_metrics_index_20250301000000","_score":3.3993711,"_source":{"desc_zh":"服务提供者初级随访药物","doc_id":"rm-001403"},"sort":[3.3993711,"rm-001403"]},{"_id":"rm-002876","_index":"report_metrics_index_20250301000000","_score":1.8067822,"_source":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_zh_icu

Файл: `queries/374_ml_zh_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002188","_index":"entities_search_20250301000000","_score":5.2690754,"_source":{"doc_id":"en-002188"},"sort":[5.2690754,"en-002188"]},{"_id":"en-003115","_index":"entities_search_20250301000000","_score":4.964116,"_source":{"doc_id":"en-003115"},"sort":[4.964116,"en-003115"]},{"_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ja_match_0

Файл: `queries/376_ml_ja_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0032197","_index":"hedis_scorecard_2024_20240115083000","_score":5.218379,"_source":{"desc_ja":"血圧小児科小児科小児科","doc_id":"hs24-0032197"},"highlight":{"desc_ja":["血圧\u003cem\u003e小児\u003c/em\u003e\u003cem\u003e科\u003c/em\u003e\u003cem\u003e小児\u00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ja_phrase_0

Файл: `queries/377_ml_ja_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0356605","_index":"hedis_scorecard_2024_20240115083000","_score":6.652281,"_source":{"desc_ja":"受診小児科ワクチン検診小児科ワクチン","doc_id":"hs24-0356605"},"sort":[6.652281,"hs24-0356605"]},{"_id":"hs24-0217681","_index":"hedis_scorecard_2024_20240115083000…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ja_match_1

Файл: `queries/378_ml_ja_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002939","_index":"entities_search_20250301000000","_score":2.2759635,"_source":{"desc_ja":"指標病院遵守センター遵守管理循環器","doc_id":"en-002939"},"highlight":{"desc_ja":["指標病院\u003cem\u003e遵守\u003c/em\u003eセンター\u003cem\u003e遵守\u003c/em\…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ja_phrase_1

Файл: `queries/379_ml_ja_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002428","_index":"entities_search_20250301000000","_score":2.9899578,"_source":{"desc_ja":"結果 ワクチン 循環器 センター 遵守 がん サービス 品質 受診","doc_id":"en-002428"},"sort":[2.9899578,"en-002428"]},{"_id":"en-003152","_index":"entities_search_20250…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ja_match_2

Файл: `queries/380_ml_ja_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000209","_index":"report_metrics_index_20250301000000","_score":2.7436872,"_source":{"desc_ja":"接種 患者 患者 結果","doc_id":"rm-000209"},"highlight":{"desc_ja":["接種 \u003cem\u003e患者\u003c/em\u003e \u003cem\u003e患者\u003c/em\u003e 結果"]},"sort":[2.7436872,"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ja_phrase_2

Файл: `queries/381_ml_ja_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001723","_index":"report_metrics_index_20250301000000","_score":2.9414372,"_source":{"desc_ja":"病院センターサービス年次患者患者ケア医師患者","doc_id":"rm-001723"},"sort":[2.9414372,"rm-001723"]},{"_id":"rm-001982","_index":"report_metrics_index_202503010000…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ja_icu

Файл: `queries/382_ml_ja_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000564","_index":"entities_search_20250301000000","_score":4.2836313,"_source":{"doc_id":"en-000564"},"sort":[4.2836313,"en-000564"]},{"_id":"en-000655","_index":"entities_search_20250301000000","_score":4.051135,"_source":{"doc_id":"en-000655"},"sort":[4.051135,"en-000655"]},{"_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ko_match_0

Файл: `queries/384_ml_ko_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0232946","_index":"hedis_scorecard_2024_20240115083000","_score":6.958394,"_source":{"desc_ko":"심장내과 지역 심장내과","doc_id":"hs24-0232946"},"highlight":{"desc_ko":["\u003cem\u003e심장\u003c/em\u003e\u003cem\u003e내과\u003c/em\u003e 지역 \u003cem\u003e심장…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ko_phrase_0

Файл: `queries/385_ml_ko_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0001776","_index":"hedis_scorecard_2024_20240115083000","_score":6.3584776,"_source":{"desc_ko":"심장내과 서비스 병원","doc_id":"hs24-0001776"},"sort":[6.3584776,"hs24-0001776"]},{"_id":"hs24-0022348","_index":"hedis_scorecard_2024_20240115083000","_score":6.3584776,"_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ko_match_1

Файл: `queries/386_ml_ko_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000937","_index":"entities_search_20250301000000","_score":3.065059,"_source":{"desc_ko":"암 환자 일차","doc_id":"en-000937"},"highlight":{"desc_ko":["암 환자 \u003cem\u003e일차\u003c/em\u003e"]},"sort":[3.065059,"en-000937"]},{"_id":"en-002882","_index":"entities_searc…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ko_phrase_1

Файл: `queries/387_ml_ko_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-001107","_index":"entities_search_20250301000000","_score":6.763556,"_source":{"desc_ko":"일차 의사 환자 지표","doc_id":"en-001107"},"sort":[6.763556,"en-001107"]},{"_id":"en-004127","_index":"entities_search_20250301000000","_score":6.0017056,"_source":{"desc_ko":"센터…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ko_match_2

Файл: `queries/388_ml_ko_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001487","_index":"report_metrics_index_20250301000000","_score":2.5506988,"_source":{"desc_ko":"순응도 일차 혈액 심장내과 환자 혈액 품질","doc_id":"rm-001487"},"highlight":{"desc_ko":["순응도 일차 \u003cem\u003e혈액\u003c/em\u003e 심장내과 환자 \u003…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ko_phrase_2

Файл: `queries/389_ml_ko_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-002023","_index":"report_metrics_index_20250301000000","_score":3.0451193,"_source":{"desc_ko":"품질 관리 혈액 혈압 당뇨병 제공자","doc_id":"rm-002023"},"sort":[3.0451193,"rm-002023"]},{"_id":"rm-001914","_index":"report_metrics_index_20250301000000","_score":1.8340…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ko_icu

Файл: `queries/390_ml_ko_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-001641","_index":"entities_search_20250301000000","_score":4.297632,"_source":{"doc_id":"en-001641"},"sort":[4.297632,"en-001641"]},{"_id":"en-001602","_index":"entities_search_20250301000000","_score":4.26841,"_source":{"doc_id":"en-001602"},"sort":[4.26841,"en-001602"]},{"_id":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ar_match_0

Файл: `queries/392_ml_ar_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0047378","_index":"hedis_scorecard_2024_20240115083000","_score":2.817291,"_source":{"desc_ar":"فحص فحص صحة فحص","doc_id":"hs24-0047378"},"highlight":{"desc_ar":["\u003cem\u003eفحص\u003c/em\u003e \u003cem\u003eفحص\u003c/em\u003e صحة \u003cem\u003eفحص\u00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ar_phrase_0

Файл: `queries/393_ml_ar_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0063422","_index":"hedis_scorecard_2024_20240115083000","_score":4.185315,"_source":{"desc_ar":"مريض فحص السكري","doc_id":"hs24-0063422"},"sort":[4.185315,"hs24-0063422"]},{"_id":"hs24-0075497","_index":"hedis_scorecard_2024_20240115083000","_score":4.185315,"_sour…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ar_match_1

Файл: `queries/394_ml_ar_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002805","_index":"entities_search_20250301000000","_score":2.238777,"_source":{"desc_ar":"صحة مريض سنوي سنوي السكري سنوي مزود رعاية","doc_id":"en-002805"},"highlight":{"desc_ar":["صحة مريض \u003cem\u003eسنوي\u003c/em\u003e \u003cem\u00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ar_phrase_1

Файл: `queries/395_ml_ar_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002141","_index":"entities_search_20250301000000","_score":3.1937666,"_source":{"desc_ar":"سنوي زيارة طوارئ دواء طوارئ دواء","doc_id":"en-002141"},"sort":[3.1937666,"en-002141"]},{"_id":"en-001285","_index":"entities_search_20250301000000","_score":3.00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ar_match_2

Файл: `queries/396_ml_ar_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001128","_index":"report_metrics_index_20250301000000","_score":2.2505534,"_source":{"desc_ar":"عيادة رعاية مزود شبكة صحة أولية خدمة شبكة","doc_id":"rm-001128"},"highlight":{"desc_ar":["عيادة رعاية مزود \u003cem\u003eشبكة\u003c/…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ar_phrase_2

Файл: `queries/397_ml_ar_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001964","_index":"report_metrics_index_20250301000000","_score":3.8256688,"_source":{"desc_ar":"عيادة زيارة شبكة مزود","doc_id":"rm-001964"},"sort":[3.8256688,"rm-001964"]},{"_id":"rm-000105","_index":"report_metrics_index_20250301000000","_score":3.6079984,"_so…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_ar_icu

Файл: `queries/398_ml_ar_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003736","_index":"entities_search_20250301000000","_score":4.14878,"_source":{"doc_id":"en-003736"},"sort":[4.14878,"en-003736"]},{"_id":"en-004870","_index":"entities_search_20250301000000","_score":3.8411732,"_source":{"doc_id":"en-004870"},"sort":[3.8411732,"en-004870"]},{"_id…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_he_match_0

Файл: `queries/400_ml_he_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0373284","_index":"hedis_scorecard_2024_20240115083000","_score":2.8728497,"_source":{"desc_he":"איכות איכות איכות","doc_id":"hs24-0373284"},"highlight":{"desc_he":["\u003cem\u003eאיכות\u003c/em\u003e \u003cem\u003eאיכות\u003c/em\u003e \u003cem\u003eא�…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_he_phrase_0

Файл: `queries/401_ml_he_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0006005","_index":"hedis_scorecard_2024_20240115083000","_score":4.1798,"_source":{"desc_he":"איכות מדד קהילה","doc_id":"hs24-0006005"},"sort":[4.1798,"hs24-0006005"]},{"_id":"hs24-0017100","_index":"hedis_scorecard_2024_20240115083000","_score":4.1798,"_source":{"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_he_match_1

Файл: `queries/402_ml_he_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003160","_index":"entities_search_20250301000000","_score":2.2902243,"_source":{"desc_he":"קהילה אזורי סוכרת ראשוני אזורי","doc_id":"en-003160"},"highlight":{"desc_he":["קהילה \u003cem\u003eאזורי\u003c/em\u003e סוכרת ראשוני \u003cem\…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_he_phrase_1

Файл: `queries/403_ml_he_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003119","_index":"entities_search_20250301000000","_score":4.426801,"_source":{"desc_he":"בריאות אזורי בריאות בריאות","doc_id":"en-003119"},"sort":[4.426801,"en-003119"]},{"_id":"en-000988","_index":"entities_search_20250301000000","_score":3.483444,"_sourc…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_he_match_2

Файл: `queries/404_ml_he_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000459","_index":"report_metrics_index_20250301000000","_score":2.4046812,"_source":{"desc_he":"חיסון ביקור קרדיולוגיה תוצאה חיסון","doc_id":"rm-000459"},"highlight":{"desc_he":["\u003cem\u003eחיסון\u003c/em\u003e ביקור קרדיולוגיה…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_he_phrase_2

Файл: `queries/405_ml_he_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000784","_index":"report_metrics_index_20250301000000","_score":2.6458693,"_source":{"desc_he":"רופא ספק שירות רשת תוצאה טיפול בדיקה תרופות חיסון מעקב","doc_id":"rm-000784"},"sort":[2.6458693,"rm-000784"]},{"_id":"rm-000122","_index":"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_he_icu

Файл: `queries/406_ml_he_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004643","_index":"entities_search_20250301000000","_score":4.2665777,"_source":{"doc_id":"en-004643"},"sort":[4.2665777,"en-004643"]},{"_id":"en-003128","_index":"entities_search_20250301000000","_score":4.0421033,"_source":{"doc_id":"en-003128"},"sort":[4.0421033,"en-003128"]},{…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_hi_match_0

Файл: `queries/408_ml_hi_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0096943","_index":"hedis_scorecard_2024_20240115083000","_score":2.90285,"_source":{"desc_hi":"केंद्र केंद्र केंद्र","doc_id":"hs24-0096943"},"highlight":{"desc_hi":["\u003cem\u003eकेंद्र\u003c/em\u003e \u003cem\u003eकेंद�…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_hi_phrase_0

Файл: `queries/409_ml_hi_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0086584","_index":"hedis_scorecard_2024_20240115083000","_score":4.1984487,"_source":{"desc_hi":"प्रदाता केंद्र आपातकालीन","doc_id":"hs24-0086584"},"sort":[4.1984487,"hs24-0086584"]},{"_id":"hs24-0098943","_index":"hedis_scorecard_202…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_hi_match_1

Файл: `queries/410_ml_hi_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004486","_index":"entities_search_20250301000000","_score":2.452865,"_source":{"desc_hi":"क्लिनिक अनुवर्ती अनुवर्ती वार्षिक","doc_id":"en-004486"},"highlight":{"desc_hi":["क्लिनिक \u003cem\u003eअनुव…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_hi_phrase_1

Файл: `queries/411_ml_hi_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-001967","_index":"entities_search_20250301000000","_score":2.290699,"_source":{"desc_hi":"अनुवर्ती दौरा दवा स्वास्थ्य देखभाल","doc_id":"en-001967"},"sort":[2.290699,"en-001967"]},{"_id":"en-004779","_index":"entities_sea…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_hi_match_2

Файл: `queries/412_ml_hi_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001094","_index":"report_metrics_index_20250301000000","_score":2.480597,"_source":{"desc_hi":"पालन आपातकालीन क्षेत्रीय देखभाल सेवा सेवा जांच टीकाकरण","doc_id":"rm-001094"},"highlight":{…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_hi_phrase_2

Файл: `queries/413_ml_hi_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-002058","_index":"report_metrics_index_20250301000000","_score":4.0066767,"_source":{"desc_hi":"सेवा क्लिनिक प्राथमिक केंद्र टीकाकरण","doc_id":"rm-002058"},"sort":[4.0066767,"rm-002058"]},{"_id":"rm-000746","_index":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_hi_icu

Файл: `queries/414_ml_hi_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003474","_index":"entities_search_20250301000000","_score":4.1209984,"_source":{"doc_id":"en-003474"},"sort":[4.1209984,"en-003474"]},{"_id":"en-000180","_index":"entities_search_20250301000000","_score":3.8640246,"_source":{"doc_id":"en-000180"},"sort":[3.8640246,"en-000180"]},{…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_th_match_0

Файл: `queries/416_ml_th_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0108562","_index":"hedis_scorecard_2024_20240115083000","_score":2.9535968,"_source":{"desc_th":"มะเร็ง มะเร็ง มะเร็ง","doc_id":"hs24-0108562"},"highlight":{"desc_th":["\u003cem\u003eมะเร็ง\u003c/em\u003e \u003cem\u003eมะเ�…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_th_phrase_0

Файл: `queries/417_ml_th_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0062920","_index":"hedis_scorecard_2024_20240115083000","_score":4.397958,"_source":{"desc_th":"การดูแล มะเร็ง หัวใจ","doc_id":"hs24-0062920"},"sort":[4.397958,"hs24-0062920"]},{"_id":"hs24-0101494","_index":"hedis_scorecard_2024_202401150830…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_th_match_1

Файл: `queries/418_ml_th_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-001219","_index":"entities_search_20250301000000","_score":3.7168384,"_source":{"desc_th":"ผู้ป่วยควบคุมมะเร็งผู้ป่วยมะเร็งประจำปีผู้ป่วยคัดกรอง","doc_id":"en-001219"},"highl…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_th_phrase_1

Файл: `queries/419_ml_th_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003912","_index":"entities_search_20250301000000","_score":3.6956286,"_source":{"desc_th":"ศูนย์ วัคซีน ประจำปี ความดัน ผู้ป่วย การดูแล ประจำปี เลือด","doc_id":"en-003912"},"sort…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_th_match_2

Файл: `queries/420_ml_th_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-002655","_index":"report_metrics_index_20250301000000","_score":2.5284657,"_source":{"desc_th":"บริการ ผู้ป่วย ศูนย์ เบาหวาน เบาหวาน","doc_id":"rm-002655"},"highlight":{"desc_th":["บริการ ผู้ป่�…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_th_phrase_2

Файл: `queries/421_ml_th_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001400","_index":"report_metrics_index_20250301000000","_score":4.106388,"_source":{"desc_th":"คุณภาพ เบาหวาน ควบคุม ประจำปี","doc_id":"rm-001400"},"sort":[4.106388,"rm-001400"]},{"_id":"rm-002451","_index":"report_metrics_index…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_th_icu

Файл: `queries/422_ml_th_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004045","_index":"entities_search_20250301000000","_score":8.137218,"_source":{"doc_id":"en-004045"},"sort":[8.137218,"en-004045"]},{"_id":"en-002397","_index":"entities_search_20250301000000","_score":7.8126173,"_source":{"doc_id":"en-002397"},"sort":[7.8126173,"en-002397"]},{"_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_de_match_0

Файл: `queries/424_ml_de_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0217768","_index":"hedis_scorecard_2024_20240115083000","_score":2.7847524,"_source":{"desc_de":"Hausarzt Hausarzt Nachsorge Hausarzt","doc_id":"hs24-0217768"},"highlight":{"desc_de":["\u003cem\u003eHausarzt\u003c/em\u003e \u003cem\u003eHausarzt\u003c/em\u003e Nachsorge \u003ce…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_de_phrase_0

Файл: `queries/425_ml_de_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0255306","_index":"hedis_scorecard_2024_20240115083000","_score":4.2030325,"_source":{"desc_de":"Blutdruck Hausarzt Hausarzt Arzt Kennzahl Medikamente Hausarzt Arzt","doc_id":"hs24-0255306"},"sort":[4.2030325,"hs24-0255306"]},{"_id":"hs24-0012878","_index":"hedis_scorecard_2024…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_de_match_1

Файл: `queries/426_ml_de_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000686","_index":"entities_search_20250301000000","_score":2.7853463,"_source":{"desc_de":"Blut Anbieter Blut","doc_id":"en-000686"},"highlight":{"desc_de":["\u003cem\u003eBlut\u003c/em\u003e Anbieter \u003cem\u003eBlut\u003c/em\u003e"]},"sort":[2.7853463,"en-000686"]},{"_id":"en…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_de_phrase_1

Файл: `queries/427_ml_de_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002704","_index":"entities_search_20250301000000","_score":3.3998241,"_source":{"desc_de":"regional Vorsorgeuntersuchung Blutdruck Blut Blutdruck Kardiologie","doc_id":"en-002704"},"sort":[3.3998241,"en-002704"]},{"_id":"en-001495","_index":"entities_search_20250301000000","_scor…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_de_match_2

Файл: `queries/428_ml_de_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000821","_index":"report_metrics_index_20250301000000","_score":2.1351187,"_source":{"desc_de":"Kardiologie Therapietreue Kennzahl Therapietreue","doc_id":"rm-000821"},"highlight":{"desc_de":["Kardiologie Therapietreue \u003cem\u003eKennzahl\u003c/em\u003e Therapietreue"]},"sort"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_de_phrase_2

Файл: `queries/429_ml_de_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-002538","_index":"report_metrics_index_20250301000000","_score":1.6007714,"_source":{"desc_de":"Therapietreue regional Gesundheit Ergebnis Kennzahl Vorsorgeuntersuchung","doc_id":"rm-002538"},"sort":[1.6007714,"rm-002538"]},{"_id":"rm-002348","_index":"report_metrics_index_202503…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_de_icu

Файл: `queries/430_ml_de_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002966","_index":"entities_search_20250301000000","_score":4.1205473,"_source":{"doc_id":"en-002966"},"sort":[4.1205473,"en-002966"]},{"_id":"en-002280","_index":"entities_search_20250301000000","_score":3.9846206,"_source":{"doc_id":"en-002280"},"sort":[3.9846206,"en-002280"]},{…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_es_match_0

Файл: `queries/432_ml_es_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0144870","_index":"hedis_scorecard_2024_20240115083000","_score":2.8243008,"_source":{"desc_es":"anual diabetes anual anual","doc_id":"hs24-0144870"},"highlight":{"desc_es":["\u003cem\u003eanual\u003c/em\u003e diabetes \u003cem\u003eanual\u003c/em\u003e \u003cem\u003eanual\u003…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_es_phrase_0

Файл: `queries/433_ml_es_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0001623","_index":"hedis_scorecard_2024_20240115083000","_score":4.1992483,"_source":{"desc_es":"diabetes anual visita","doc_id":"hs24-0001623"},"sort":[4.1992483,"hs24-0001623"]},{"_id":"hs24-0023776","_index":"hedis_scorecard_2024_20240115083000","_score":4.1992483,"_source":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_es_match_1

Файл: `queries/434_ml_es_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002476","_index":"entities_search_20250301000000","_score":2.937518,"_source":{"desc_es":"red red atención red vacunación","doc_id":"en-002476"},"highlight":{"desc_es":["\u003cem\u003ered\u003c/em\u003e \u003cem\u003ered\u003c/em\u003e atención \u003cem\u003ered\u003c/em\u003e…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_es_phrase_1

Файл: `queries/435_ml_es_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-001369","_index":"entities_search_20250301000000","_score":4.079506,"_source":{"desc_es":"sangre atención red proveedor","doc_id":"en-001369"},"sort":[4.079506,"en-001369"]},{"_id":"en-003610","_index":"entities_search_20250301000000","_score":2.9642253,"_source":{"desc_es":"car…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_es_match_2

Файл: `queries/436_ml_es_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001497","_index":"report_metrics_index_20250301000000","_score":2.2785535,"_source":{"desc_es":"atención medicación urgencias primaria red urgencias adherencia","doc_id":"rm-001497"},"highlight":{"desc_es":["atención medicación \u003cem\u003eurgencias\u003c/em\u003e primaria …
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_es_phrase_2

Файл: `queries/437_ml_es_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001391","_index":"report_metrics_index_20250301000000","_score":3.5843418,"_source":{"desc_es":"visita urgencias pediatría paciente","doc_id":"rm-001391"},"sort":[3.5843418,"rm-001391"]},{"_id":"rm-002534","_index":"report_metrics_index_20250301000000","_score":3.4577258,"_sourc…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_es_icu

Файл: `queries/438_ml_es_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-003380","_index":"entities_search_20250301000000","_score":4.32574,"_source":{"doc_id":"en-003380"},"sort":[4.32574,"en-003380"]},{"_id":"en-001362","_index":"entities_search_20250301000000","_score":3.895084,"_source":{"doc_id":"en-001362"},"sort":[3.895084,"en-001362"]},{"_id":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_tr_match_0

Файл: `queries/440_ml_tr_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0393377","_index":"hedis_scorecard_2024_20240115083000","_score":2.7869346,"_source":{"desc_tr":"bölgesel hekim bölgesel bölgesel sağlık bölgesel","doc_id":"hs24-0393377"},"highlight":{"desc_tr":["\u003cem\u003ebölgesel\u003c/em\u003e hekim \u003cem\u003ebölgesel\u003c/…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_tr_phrase_0

Файл: `queries/441_ml_tr_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0000974","_index":"hedis_scorecard_2024_20240115083000","_score":4.191141,"_source":{"desc_tr":"bölgesel sağlık çocuk","doc_id":"hs24-0000974"},"sort":[4.191141,"hs24-0000974"]},{"_id":"hs24-0072809","_index":"hedis_scorecard_2024_20240115083000","_score":4.191141,"_source"…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_tr_match_1

Файл: `queries/442_ml_tr_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000281","_index":"entities_search_20250301000000","_score":2.5914934,"_source":{"desc_tr":"aşı aşı birinci merkez","doc_id":"en-000281"},"highlight":{"desc_tr":["\u003cem\u003eaşı\u003c/em\u003e \u003cem\u003eaşı\u003c/em\u003e birinci merkez"]},"sort":[2.5914934,"en-0002…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_tr_phrase_1

Файл: `queries/443_ml_tr_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002901","_index":"entities_search_20250301000000","_score":3.9673047,"_source":{"desc_tr":"bakım aşı aşılama ziyaret","doc_id":"en-002901"},"sort":[3.9673047,"en-002901"]},{"_id":"en-000479","_index":"entities_search_20250301000000","_score":3.252221,"_source":{"desc_tr":"kl…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_tr_match_2

Файл: `queries/444_ml_tr_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000255","_index":"report_metrics_index_20250301000000","_score":2.3126326,"_source":{"desc_tr":"kanser kanser kanser kan ölçüt hekim","doc_id":"rm-000255"},"highlight":{"desc_tr":["\u003cem\u003ekanser\u003c/em\u003e \u003cem\u003ekanser\u003c/em\u003e \u003cem\u003ekanser\u00…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_tr_phrase_2

Файл: `queries/445_ml_tr_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-001195","_index":"report_metrics_index_20250301000000","_score":2.5400095,"_source":{"desc_tr":"bölgesel İstanbul basınç ilaç kanser kardiyoloji kalite kardiyoloji çocuk sonuç","doc_id":"rm-001195"},"sort":[2.5400095,"rm-001195"]},{"_id":"rm-002537","_index":"report_metric…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_tr_icu

Файл: `queries/446_ml_tr_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000014","_index":"entities_search_20250301000000","_score":3.6771395,"_source":{"doc_id":"en-000014"},"sort":[3.6771395,"en-000014"]},{"_id":"en-003076","_index":"entities_search_20250301000000","_score":3.484415,"_source":{"doc_id":"en-003076"},"sort":[3.484415,"en-003076"]},{"_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_mixed_match_0

Файл: `queries/448_ml_mixed_match_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0154738","_index":"hedis_scorecard_2024_20240115083000","_score":6.03076,"_source":{"desc_mixed":"vaccination תוצאה годовой 质量 vaccination","doc_id":"hs24-0154738"},"highlight":{"desc_mixed":["\u003cem\u003evaccination\u003c/em\u003e תוצאה годовой �…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_mixed_phrase_0

Файл: `queries/449_ml_mixed_phrase_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_mixed_match_1

Файл: `queries/450_ml_mixed_match_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-004003","_index":"entities_search_20250301000000","_score":4.156245,"_source":{"desc_mixed":"服薬 Arzt خدمة ภูมิภาค İstanbul kalite сеть pediatric","doc_id":"en-004003"},"highlight":{"desc_mixed":["服薬 Arzt \u003cem\u003eخدمة\u003c/em\u003e ภู�…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_mixed_phrase_1

Файл: `queries/451_ml_mixed_phrase_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_mixed_match_2

Файл: `queries/452_ml_mixed_match_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-002973","_index":"report_metrics_index_20250301000000","_score":4.943264,"_source":{"desc_mixed":"physician médico طوارئ","doc_id":"rm-002973"},"highlight":{"desc_mixed":["physician \u003cem\u003emédico\u003c/em\u003e طوارئ"]},"sort":[4.943264,"rm-002973"]},{"_id":"rm…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_mixed_phrase_2

Файл: `queries/453_ml_mixed_phrase_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_mixed_icu

Файл: `queries/454_ml_mixed_icu.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002381","_index":"entities_search_20250301000000","_score":4.9081874,"_source":{"doc_id":"en-002381"},"sort":[4.9081874,"en-002381"]},{"_id":"en-004834","_index":"entities_search_20250301000000","_score":4.9081874,"_source":{"doc_id":"en-004834"},"sort":[4.9081874,"en-004834"]},{…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_all_0

Файл: `queries/456_ml_all_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-002859","_index":"entities_search_20250301000000","_score":5.8107066,"_source":{"doc_id":"en-002859"},"sort":[5.8107066,"en-002859"]},{"_id":"rm-002064","_index":"report_metrics_index_20250301000000","_score":5.707139,"_source":{"doc_id":"rm-002064"},"sort":[5.707139,"rm-002064"]…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_all_1

Файл: `queries/457_ml_all_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000373","_index":"entities_search_20250301000000","_score":4.888214,"_source":{"doc_id":"en-000373"},"sort":[4.888214,"en-000373"]},{"_id":"en-000801","_index":"entities_search_20250301000000","_score":4.888214,"_source":{"doc_id":"en-000801"},"sort":[4.888214,"en-000801"]},{"_id…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_all_2

Файл: `queries/458_ml_all_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000662","_index":"entities_search_20250301000000","_score":4.888214,"_source":{"doc_id":"en-000662"},"sort":[4.888214,"en-000662"]},{"_id":"en-003884","_index":"entities_search_20250301000000","_score":4.561625,"_source":{"doc_id":"en-003884"},"sort":[4.561625,"en-003884"]},{"_id…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_all_3

Файл: `queries/459_ml_all_3.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_all_4

Файл: `queries/460_ml_all_4.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":0}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### ml_all_5

Файл: `queries/461_ml_all_5.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-001491","_index":"entities_search_20250301000000","_score":8.331213,"_source":{"doc_id":"en-001491"},"sort":[8.331213,"en-001491"]},{"_id":"en-004337","_index":"entities_search_20250301000000","_score":8.331213,"_source":{"doc_id":"en-004337"},"sort":[8.331213,"en-004337"]},{"_id…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_nulls_0

Файл: `queries/477_edge_nulls_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0000020","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"data_owner_id":"","doc_id":"hs24-0000020","pcp_id":"PCP02421","row_type":"subtotal"},"sort":["hs24-0000020","hs24-0000020"]},{"_id":"hs24-0000021","_index":"hedis_scorecard_2024_20240115083000","_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_ties_0

Файл: `queries/478_edge_ties_0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0000025","_ignored":["desc_en.keyword"],"_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"doc_id":"hs24-0000025","group_id":"G054"},"sort":["G054","hs24-0000025"]},{"_id":"hs24-0000059","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_nulls_1

Файл: `queries/479_edge_nulls_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me25-0000020","_index":"medical_expense_2025_20250115083000","_score":null,"_source":{"data_owner_id":"","doc_id":"me25-0000020","pcp_id":"PCP01505","row_type":"subtotal"},"sort":["me25-0000020","me25-0000020"]},{"_id":"me25-0000021","_index":"medical_expense_2025_20250115083000","_…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_ties_1

Файл: `queries/480_edge_ties_1.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"medical_expense_2025","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2025","index_uuid":"_na_","reason":"no such index [medical_expense_2025]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me25-0000025","_index":"medical_expense_2025_20250115083000","_score":null,"_source":{"doc_id":"me25-0000025","group_id":"G137"},"sort":["G137","me25-0000025"]},{"_id":"me25-0000059","_index":"medical_expense_2025_20250115083000","_score":null,"_source":{"doc_id":"me25-0000059","gro…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_nulls_2

Файл: `queries/481_edge_nulls_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000020","_index":"entities_search_20250301000000","_score":null,"_source":{"data_owner_id":"","doc_id":"en-000020","pcp_id":"PCP03172","row_type":"member"},"sort":["en-000020","en-000020"]},{"_id":"en-000021","_index":"entities_search_20250301000000","_score":null,"_source":{"doc…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_ties_2

Файл: `queries/482_edge_ties_2.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource.type":"index_or_alias","root_cause":[{"index":"entities_search","index_uuid":"_na_","reason":"no such index [entities_search]","resource.id":"entities_search","resource…
$.hits:
  - golden: {"hits":[{"_id":"en-000025","_ignored":["desc_en.keyword"],"_index":"entities_search_20250301000000","_score":null,"_source":{"doc_id":"en-000025","group_id":"G068"},"sort":["G068","en-000025"]},{"_id":"en-000059","_index":"entities_search_20250301000000","_score":null,"_source":{"doc_id":"en-000059…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_nulls_3

Файл: `queries/483_edge_nulls_3.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000020","_index":"report_metrics_index_20250301000000","_score":null,"_source":{"data_owner_id":"","doc_id":"rm-000020","pcp_id":"PCP00824","row_type":"total"},"sort":["rm-000020","rm-000020"]},{"_id":"rm-000021","_index":"report_metrics_index_20250301000000","_score":null,"_sour…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_ties_3

Файл: `queries/484_edge_ties_3.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"report_metrics_index","resource.type":"index_or_alias","root_cause":[{"index":"report_metrics_index","index_uuid":"_na_","reason":"no such index [report_metrics_index]","resource.id":"r…
$.hits:
  - golden: {"hits":[{"_id":"rm-000025","_ignored":["desc_en.keyword"],"_index":"report_metrics_index_20250301000000","_score":null,"_source":{"doc_id":"rm-000025","group_id":"G028"},"sort":["G028","rm-000025"]},{"_id":"rm-000059","_index":"report_metrics_index_20250301000000","_score":null,"_source":{"doc_id":…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_nulls_4

Файл: `queries/485_edge_nulls_4.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-000020","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"data_owner_id":"","doc_id":"qo25-000020","pcp_id":"PCP03271","row_type":"member"},"sort":["qo25-000020","qo25-000020"]},{"_id":"qo25-000021","_index":"quality_operational_extended_2025…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_ties_4

Файл: `queries/486_edge_ties_4.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no such index [quality_operational_extended_2025]","resource.id":"quality_operational_extended_2025","resource.type":"index_or_alias","root_cause":[{"index":"quality_operational_extended_2025","index_uuid":"_na_","reason":"no…
$.hits:
  - golden: {"hits":[{"_id":"qo25-000025","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"doc_id":"qo25-000025","group_id":"G137"},"sort":["G137","qo25-000025"]},{"_id":"qo25-000059","_index":"quality_operational_extended_2025_20250115083000","_score":null,"_source":{"doc_i…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_long_string_match

Файл: `queries/494_edge_long_string_match.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[{"_id":"hs24-0000000","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"doc_id":"hs24-0000000"},"sort":["hs24-0000000","hs24-0000000"]},{"_id":"hs24-0000001","_index":"hedis_scorecard_2024_20240115083000","_score":null,"_source":{"doc_id":"hs24-0000001"},"sort":["hs24…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_size0

Файл: `queries/495_edge_size0.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"hedis_scorecard_2024","resource.type":"index_or_alias","root_cause":[{"index":"hedis_scorecard_2024","index_uuid":"_na_","reason":"no such index [hedis_scorecard_2024]","resource.id":"h…
$.hits:
  - golden: {"hits":[],"max_score":null,"total":{"relation":"eq","value":400000}}
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### edge_from_beyond

Файл: `queries/496_edge_from_beyond.json`, различий: 4

```diff
$status:
  - golden: 200
  + actual: 404
$.error:
  - golden: <absent>
  + actual: {"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"medical_expense_2024","resource.type":"index_or_alias","root_cause":[{"index":"medical_expense_2024","index_uuid":"_na_","reason":"no such index [medical_expense_2024]","resource.id":"m…
$.hits:
  - golden: {"hits":[{"_id":"me24-0009990","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0009990"},"sort":["me24-0009990","me24-0009990"]},{"_id":"me24-0009991","_index":"medical_expense_2024_20240115083000","_score":null,"_source":{"doc_id":"me24-0009991"},"sort":["me24…
  + actual: <absent>
$.status:
  - golden: <absent>
  + actual: 404
```

### count_all

Файл: `queries/498_count_all.json`, различий: 1

```diff
$.count:
  - golden: 988600
  + actual: 975600
```

## Все запросы

| # | запрос | результат | эталон, мс | текущий, мс |
|---|---|---|---:|---:|
| 1 | hedis_filter_BCS_2024 | ❌ (4) | 142.0 | 10.1 |
| 2 | hedis_terms_BCS_2024 | ❌ (4) | 218.5 | 0.5 |
| 3 | hedis_filter_CCS_2025 | ❌ (4) | 76.8 | 0.4 |
| 4 | hedis_terms_CCS_2025 | ❌ (4) | 44.3 | 0.4 |
| 5 | hedis_filter_COL_2024 | ❌ (4) | 22.8 | 0.4 |
| 6 | hedis_terms_COL_2024 | ❌ (4) | 103.1 | 0.4 |
| 7 | hedis_filter_CDC_2025 | ❌ (4) | 5.4 | 0.4 |
| 8 | hedis_terms_CDC_2025 | ❌ (4) | 26.1 | 0.4 |
| 9 | hedis_filter_CBP_2024 | ❌ (4) | 28.5 | 0.4 |
| 10 | hedis_terms_CBP_2024 | ❌ (4) | 41.4 | 0.4 |
| 11 | hedis_filter_AMM_2025 | ❌ (4) | 5.5 | 0.4 |
| 12 | hedis_terms_AMM_2025 | ❌ (4) | 9.1 | 0.4 |
| 13 | hedis_filter_ADD_2024 | ❌ (4) | 16.7 | 0.3 |
| 14 | hedis_terms_ADD_2024 | ❌ (4) | 33.3 | 0.3 |
| 15 | hedis_filter_W30_2025 | ❌ (4) | 31.9 | 0.4 |
| 16 | hedis_terms_W30_2025 | ❌ (4) | 20.3 | 0.3 |
| 17 | hedis_filter_WCV_2024 | ❌ (4) | 20.1 | 0.4 |
| 18 | hedis_terms_WCV_2024 | ❌ (4) | 17.4 | 0.3 |
| 19 | hedis_filter_IMA_2025 | ❌ (4) | 11.6 | 0.3 |
| 20 | hedis_terms_IMA_2025 | ❌ (4) | 3.6 | 0.3 |
| 21 | hedis_filter_CIS_2024 | ❌ (4) | 17.9 | 0.4 |
| 22 | hedis_terms_CIS_2024 | ❌ (4) | 2.8 | 0.3 |
| 23 | hedis_filter_SPC_2025 | ❌ (4) | 12.4 | 0.3 |
| 24 | hedis_terms_SPC_2025 | ❌ (4) | 3.6 | 0.3 |
| 25 | hedis_filter_SPD_2024 | ❌ (4) | 17.3 | 0.4 |
| 26 | hedis_terms_SPD_2024 | ❌ (4) | 6.3 | 0.3 |
| 27 | hedis_filter_PPC_2025 | ❌ (4) | 4.6 | 0.3 |
| 28 | hedis_terms_PPC_2025 | ❌ (4) | 6.3 | 0.2 |
| 29 | hedis_filter_OMW_2024 | ❌ (4) | 8.3 | 0.2 |
| 30 | hedis_terms_OMW_2024 | ❌ (4) | 10.2 | 0.3 |
| 31 | hedis_filter_TRC_2025 | ❌ (4) | 16.0 | 0.3 |
| 32 | hedis_terms_TRC_2025 | ❌ (4) | 5.1 | 0.3 |
| 33 | hedis_filter_FUH_2024 | ❌ (4) | 16.6 | 0.3 |
| 34 | hedis_terms_FUH_2024 | ❌ (4) | 2.7 | 0.3 |
| 35 | hedis_filter_FUM_2025 | ❌ (4) | 2.8 | 0.3 |
| 36 | hedis_terms_FUM_2025 | ❌ (4) | 8.3 | 0.3 |
| 37 | hedis_filter_AAB_2024 | ❌ (4) | 21.8 | 0.4 |
| 38 | hedis_terms_AAB_2024 | ❌ (4) | 2.7 | 0.3 |
| 39 | hedis_filter_LBP_2025 | ❌ (4) | 12.4 | 0.3 |
| 40 | hedis_terms_LBP_2025 | ❌ (4) | 3.3 | 0.3 |
| 41 | hedis_owner0_2024 | ❌ (4) | 1.0 | 0.4 |
| 42 | hedis_owner0_2025 | ❌ (4) | 1.1 | 0.3 |
| 43 | hedis_owner1_2024 | ❌ (4) | 13.8 | 0.3 |
| 44 | hedis_owner1_2025 | ❌ (4) | 3.0 | 0.3 |
| 45 | hedis_owner2_2024 | ❌ (4) | 2.3 | 0.3 |
| 46 | hedis_owner2_2025 | ❌ (4) | 3.2 | 0.2 |
| 47 | hedis_owner3_2024 | ❌ (4) | 1.7 | 0.2 |
| 48 | hedis_owner3_2025 | ❌ (4) | 2.3 | 0.3 |
| 49 | hedis_owner4_2024 | ❌ (4) | 1.2 | 0.3 |
| 50 | hedis_owner4_2025 | ❌ (4) | 1.5 | 0.2 |
| 51 | hedis_ties_rate | ❌ (4) | 3.4 | 0.3 |
| 52 | hedis_ties_target_rate | ❌ (4) | 3.0 | 0.3 |
| 53 | hedis_ties_gap_count | ❌ (4) | 8.5 | 0.3 |
| 54 | hedis_ties_compliant | ❌ (4) | 2.5 | 0.2 |
| 55 | hedis_ties_year_month | ❌ (4) | 3.0 | 0.2 |
| 56 | hedis_ties_pcp_id | ❌ (4) | 6.9 | 0.4 |
| 57 | medical_range0_2024 | ❌ (4) | 63.2 | 0.4 |
| 58 | medical_range0_2025 | ❌ (4) | 2.9 | 0.4 |
| 59 | medical_range1_2024 | ❌ (4) | 3.2 | 0.2 |
| 60 | medical_range1_2025 | ❌ (4) | 1.9 | 0.3 |
| 61 | medical_range2_2024 | ❌ (4) | 5.5 | 0.3 |
| 62 | medical_range2_2025 | ❌ (4) | 2.1 | 0.2 |
| 63 | medical_range3_2024 | ❌ (4) | 1.4 | 0.4 |
| 64 | medical_range3_2025 | ❌ (4) | 0.8 | 0.4 |
| 65 | medical_range4_2024 | ❌ (4) | 1.1 | 0.5 |
| 66 | medical_range4_2025 | ❌ (4) | 0.9 | 0.5 |
| 67 | medical_range5_2024 | ❌ (4) | 1.3 | 0.4 |
| 68 | medical_range5_2025 | ❌ (4) | 0.7 | 0.4 |
| 69 | medical_range6_2024 | ❌ (4) | 1.7 | 0.4 |
| 70 | medical_range6_2025 | ❌ (4) | 1.4 | 0.4 |
| 71 | medical_cat_IP | ✅ | 14.3 | 16.9 |
| 72 | medical_cat_OP | ✅ | 3.9 | 4.4 |
| 73 | medical_cat_ER | ✅ | 4.0 | 3.1 |
| 74 | medical_cat_RX | ✅ | 3.3 | 3.8 |
| 75 | medical_cat_PROF | ✅ | 3.4 | 5.3 |
| 76 | medical_cat_SNF | ✅ | 4.3 | 3.8 |
| 77 | medical_cat_HH | ✅ | 3.8 | 2.6 |
| 78 | medical_cat_DME | ✅ | 3.7 | 4.1 |
| 79 | medical_cat_LAB | ✅ | 4.1 | 3.4 |
| 80 | medical_cat_RAD | ✅ | 3.9 | 3.2 |
| 81 | medical_missing_rate | ❌ (4) | 1.6 | 0.2 |
| 82 | medical_missing_owner | ✅ | 1.3 | 0.5 |
| 83 | medical_sort_missing_first | ❌ (4) | 2.2 | 0.1 |
| 84 | quality_sort_qp2_admit_cnt_b1_cl1_2024 | ❌ (4) | 14.9 | 0.2 |
| 85 | quality_sort_qp2_admit_rate_b2_cl1_2025 | ❌ (4) | 4.2 | 0.2 |
| 86 | quality_sort_qp2_admit_pmpm_b3_cl1_2024 | ❌ (4) | 4.7 | 0.2 |
| 87 | quality_sort_qp2_admit_obs_b4_cl1_2025 | ❌ (4) | 4.6 | 0.1 |
| 88 | quality_sort_qp2_admit_exp_b5_cl1_2024 | ❌ (4) | 4.6 | 0.2 |
| 89 | quality_sort_qp2_er_cnt_b6_cl1_2025 | ❌ (4) | 4.3 | 0.2 |
| 90 | quality_sort_qp2_er_rate_b1_cl2_2024 | ❌ (4) | 3.5 | 0.1 |
| 91 | quality_sort_qp2_er_pmpm_b2_cl2_2025 | ❌ (4) | 4.4 | 0.1 |
| 92 | quality_sort_qp2_er_obs_b3_cl2_2024 | ❌ (4) | 4.2 | 0.1 |
| 93 | quality_sort_qp2_er_exp_b4_cl2_2025 | ❌ (4) | 3.7 | 0.1 |
| 94 | quality_sort_qp2_readmit_cnt_b5_cl2_2024 | ❌ (4) | 4.7 | 0.2 |
| 95 | quality_sort_qp2_readmit_rate_b6_cl2_2025 | ❌ (4) | 3.8 | 0.1 |
| 96 | quality_sort_qp2_readmit_pmpm_b1_cl3_2024 | ❌ (4) | 3.8 | 0.1 |
| 97 | quality_sort_qp2_readmit_obs_b2_cl3_2025 | ❌ (4) | 3.7 | 0.1 |
| 98 | quality_sort_qp2_readmit_exp_b3_cl3_2024 | ❌ (4) | 4.4 | 0.1 |
| 99 | quality_sort_qp2_cost_cnt_b4_cl3_2025 | ❌ (4) | 4.3 | 0.1 |
| 100 | quality_sort_qp2_cost_rate_b5_cl3_2024 | ❌ (4) | 4.7 | 0.1 |
| 101 | quality_sort_qp2_cost_pmpm_b6_cl3_2025 | ❌ (4) | 4.2 | 0.1 |
| 102 | quality_sort_qp2_cost_obs_b1_cl4_2024 | ❌ (4) | 3.3 | 0.1 |
| 103 | quality_sort_qp2_cost_exp_b2_cl4_2025 | ❌ (4) | 3.6 | 0.1 |
| 104 | quality_sort_qp2_util_cnt_b3_cl4_2024 | ❌ (4) | 3.2 | 0.2 |
| 105 | quality_sort_qp2_util_rate_b4_cl4_2025 | ❌ (4) | 3.3 | 0.1 |
| 106 | quality_sort_qp2_util_pmpm_b5_cl4_2024 | ❌ (4) | 4.6 | 0.1 |
| 107 | quality_sort_qp2_util_obs_b6_cl4_2025 | ❌ (4) | 3.9 | 0.1 |
| 108 | quality_sort_qp2_util_exp_b1_cl5_2024 | ❌ (4) | 3.4 | 0.1 |
| 109 | quality_sort_qp2_rx_cnt_b2_cl5_2025 | ❌ (4) | 3.8 | 0.1 |
| 110 | quality_sort_qp2_rx_rate_b3_cl5_2024 | ❌ (4) | 3.8 | 0.1 |
| 111 | quality_sort_qp2_rx_pmpm_b4_cl5_2025 | ❌ (4) | 4.0 | 0.1 |
| 112 | quality_sort_qp2_rx_obs_b5_cl5_2024 | ❌ (4) | 3.6 | 0.1 |
| 113 | quality_sort_qp2_rx_exp_b6_cl5_2025 | ❌ (4) | 4.0 | 0.1 |
| 114 | quality_sort_qp2_lab_cnt_b1_cl6_2024 | ❌ (4) | 4.4 | 0.1 |
| 115 | quality_sort_qp2_lab_rate_b2_cl6_2025 | ❌ (4) | 3.8 | 0.1 |
| 116 | quality_sort_qp2_lab_pmpm_b3_cl6_2024 | ❌ (4) | 3.8 | 0.1 |
| 117 | quality_sort_qp2_lab_obs_b4_cl6_2025 | ❌ (4) | 3.7 | 0.1 |
| 118 | quality_sort_qp2_lab_exp_b5_cl6_2024 | ❌ (4) | 3.5 | 0.1 |
| 119 | quality_sort_qp2_img_cnt_b6_cl6_2025 | ❌ (4) | 3.3 | 0.1 |
| 120 | quality_sort_qp2_img_rate_b1_cl1_2024 | ❌ (4) | 2.7 | 0.1 |
| 121 | quality_sort_qp2_img_pmpm_b2_cl1_2025 | ❌ (4) | 3.5 | 0.1 |
| 122 | quality_sort_qp2_img_obs_b3_cl1_2024 | ❌ (4) | 3.5 | 0.4 |
| 123 | quality_sort_qp2_img_exp_b4_cl1_2025 | ❌ (4) | 3.5 | 0.1 |
| 124 | quality_sort_qp2_ov_cnt_b5_cl1_2024 | ❌ (4) | 3.1 | 0.1 |
| 125 | quality_sort_qp2_ov_rate_b6_cl1_2025 | ❌ (4) | 3.6 | 0.1 |
| 126 | quality_sort_qp2_ov_pmpm_b1_cl2_2024 | ❌ (4) | 2.8 | 0.1 |
| 127 | quality_sort_qp2_ov_obs_b2_cl2_2025 | ❌ (4) | 3.8 | 0.1 |
| 128 | quality_sort_qp2_ov_exp_b3_cl2_2024 | ❌ (4) | 5.2 | 0.1 |
| 129 | quality_sort_qp2_snf_cnt_b4_cl2_2025 | ❌ (4) | 4.7 | 0.1 |
| 130 | quality_sort_qp2_snf_rate_b5_cl2_2024 | ❌ (4) | 3.0 | 0.1 |
| 131 | quality_sort_qp2_snf_pmpm_b6_cl2_2025 | ❌ (4) | 3.9 | 0.1 |
| 132 | quality_sort_qp2_snf_obs_b1_cl3_2024 | ❌ (4) | 3.2 | 0.1 |
| 133 | quality_sort_qp2_snf_exp_b2_cl3_2025 | ❌ (4) | 3.5 | 0.1 |
| 134 | quality_sort_qp2_hh_cnt_b3_cl3_2024 | ❌ (4) | 3.4 | 0.1 |
| 135 | quality_sort_qp2_hh_rate_b4_cl3_2025 | ❌ (4) | 4.6 | 0.1 |
| 136 | quality_sort_qp2_hh_pmpm_b5_cl3_2024 | ❌ (4) | 4.8 | 0.1 |
| 137 | quality_sort_qp2_hh_obs_b6_cl3_2025 | ❌ (4) | 4.9 | 0.1 |
| 138 | quality_sort_qp2_hh_exp_b1_cl4_2024 | ❌ (4) | 6.5 | 0.1 |
| 139 | quality_owner0 | ❌ (2) | 2.6 | 2.0 |
| 140 | quality_owner1 | ❌ (1) | 4.0 | 9.1 |
| 141 | quality_owner2 | ❌ (54) | 3.1 | 7.3 |
| 142 | quality_owner3 | ❌ (8) | 1.6 | 1.1 |
| 143 | quality_aggs_admit_cnt | ❌ (5) | 3.7 | 0.2 |
| 144 | quality_aggs_er_cnt | ❌ (5) | 2.4 | 0.2 |
| 145 | quality_aggs_readmit_cnt | ❌ (5) | 3.5 | 0.2 |
| 146 | quality_aggs_cost_cnt | ❌ (5) | 3.8 | 0.2 |
| 147 | quality_aggs_util_cnt | ❌ (5) | 3.9 | 0.2 |
| 148 | quality_aggs_rx_cnt | ❌ (5) | 2.5 | 0.2 |
| 149 | quality_aggs_lab_cnt | ❌ (5) | 2.4 | 0.1 |
| 150 | quality_aggs_img_cnt | ❌ (5) | 1.7 | 0.1 |
| 151 | quality_aggs_ov_cnt | ❌ (5) | 2.8 | 0.7 |
| 152 | quality_aggs_snf_cnt | ❌ (5) | 1.6 | 0.2 |
| 153 | agg_rate_by_pcp_BCS_2024 | ❌ (5) | 6.5 | 0.1 |
| 154 | agg_stats_BCS_2024 | ❌ (5) | 13.0 | 0.1 |
| 155 | agg_rate_by_pcp_CCS_2025 | ❌ (5) | 7.5 | 0.1 |
| 156 | agg_stats_CCS_2025 | ❌ (5) | 5.2 | 0.1 |
| 157 | agg_rate_by_pcp_COL_2024 | ❌ (5) | 5.3 | 0.1 |
| 158 | agg_stats_COL_2024 | ❌ (5) | 4.1 | 0.1 |
| 159 | agg_rate_by_pcp_CDC_2025 | ❌ (5) | 6.6 | 0.1 |
| 160 | agg_stats_CDC_2025 | ❌ (5) | 5.4 | 0.1 |
| 161 | agg_rate_by_pcp_CBP_2024 | ❌ (5) | 5.2 | 0.1 |
| 162 | agg_stats_CBP_2024 | ❌ (5) | 4.6 | 0.1 |
| 163 | agg_rate_by_pcp_AMM_2025 | ❌ (5) | 6.3 | 0.1 |
| 164 | agg_stats_AMM_2025 | ❌ (5) | 4.6 | 0.1 |
| 165 | agg_rate_by_pcp_ADD_2024 | ❌ (5) | 5.2 | 0.1 |
| 166 | agg_stats_ADD_2024 | ❌ (5) | 4.3 | 0.1 |
| 167 | agg_rate_by_pcp_W30_2025 | ❌ (5) | 6.7 | 0.1 |
| 168 | agg_stats_W30_2025 | ❌ (5) | 5.2 | 0.1 |
| 169 | agg_rate_by_pcp_WCV_2024 | ❌ (5) | 5.7 | 0.1 |
| 170 | agg_stats_WCV_2024 | ❌ (5) | 4.6 | 0.1 |
| 171 | agg_rate_by_pcp_IMA_2025 | ❌ (5) | 6.2 | 0.1 |
| 172 | agg_stats_IMA_2025 | ❌ (5) | 6.3 | 0.1 |
| 173 | agg_rate_by_pcp_CIS_2024 | ❌ (5) | 5.3 | 0.1 |
| 174 | agg_stats_CIS_2024 | ❌ (5) | 5.0 | 0.2 |
| 175 | agg_rate_by_pcp_SPC_2025 | ❌ (5) | 5.8 | 0.1 |
| 176 | agg_stats_SPC_2025 | ❌ (5) | 4.1 | 0.1 |
| 177 | agg_rate_by_pcp_SPD_2024 | ❌ (5) | 5.1 | 0.1 |
| 178 | agg_stats_SPD_2024 | ❌ (5) | 4.6 | 0.1 |
| 179 | agg_rate_by_pcp_PPC_2025 | ❌ (5) | 7.8 | 0.1 |
| 180 | agg_stats_PPC_2025 | ❌ (5) | 5.8 | 0.1 |
| 181 | agg_rate_by_pcp_OMW_2024 | ❌ (5) | 6.6 | 0.1 |
| 182 | agg_stats_OMW_2024 | ❌ (5) | 6.7 | 0.1 |
| 183 | agg_rate_by_pcp_TRC_2025 | ❌ (5) | 7.2 | 0.1 |
| 184 | agg_stats_TRC_2025 | ❌ (5) | 5.2 | 0.1 |
| 185 | agg_rate_by_pcp_FUH_2024 | ❌ (5) | 5.3 | 0.1 |
| 186 | agg_stats_FUH_2024 | ❌ (5) | 5.2 | 0.1 |
| 187 | agg_rate_by_pcp_FUM_2025 | ❌ (5) | 5.8 | 0.1 |
| 188 | agg_stats_FUM_2025 | ❌ (5) | 8.0 | 0.1 |
| 189 | agg_rate_by_pcp_AAB_2024 | ❌ (5) | 5.7 | 0.1 |
| 190 | agg_stats_AAB_2024 | ❌ (5) | 4.8 | 0.1 |
| 191 | agg_rate_by_pcp_LBP_2025 | ❌ (5) | 8.1 | 0.1 |
| 192 | agg_stats_LBP_2025 | ❌ (5) | 7.1 | 0.1 |
| 193 | agg_extreme_paid_amount_2024 | ❌ (5) | 7.8 | 0.1 |
| 194 | agg_extreme_paid_amount_2025 | ❌ (5) | 6.1 | 0.1 |
| 195 | agg_extreme_rate_2024 | ❌ (5) | 5.4 | 0.1 |
| 196 | agg_extreme_rate_2025 | ❌ (5) | 6.6 | 0.1 |
| 197 | agg_extreme_pmpm_2024 | ❌ (5) | 6.2 | 0.1 |
| 198 | agg_extreme_pmpm_2025 | ❌ (5) | 5.0 | 0.1 |
| 199 | agg_extreme_allowed_amount_2024 | ❌ (5) | 4.7 | 0.1 |
| 200 | agg_extreme_allowed_amount_2025 | ❌ (5) | 5.2 | 0.1 |
| 201 | agg_terms_payer_name | ✅ | 31.4 | 7.3 |
| 202 | agg_terms_data_owner_name | ✅ | 19.6 | 8.6 |
| 203 | agg_terms_group_row | ✅ | 20.6 | 5.7 |
| 204 | agg_terms_data_owner_id | ✅ | 13.5 | 8.7 |
| 205 | agg_terms_row_type | ✅ | 9.1 | 4.3 |
| 206 | agg_terms_line_of_business_id | ✅ | 8.3 | 3.7 |
| 207 | agg_owner_rank_0 | ❌ (5) | 17.9 | 0.2 |
| 208 | agg_owner_rank_1 | ❌ (5) | 10.8 | 0.2 |
| 209 | agg_owner_rank_2 | ✅ | 5.8 | 12.2 |
| 210 | pit_BCS_2024 | ❌ (0) | 99.3 | 0.2 |
| 211 | pit_CCS_2025 | ❌ (0) | 88.5 | 0.2 |
| 212 | pit_COL_2024 | ❌ (0) | 75.3 | 0.3 |
| 213 | pit_CDC_2025 | ❌ (0) | 54.0 | 0.2 |
| 214 | pit_CBP_2024 | ❌ (0) | 62.5 | 0.1 |
| 215 | pit_AMM_2025 | ❌ (0) | 47.7 | 0.1 |
| 216 | pit_ADD_2024 | ❌ (0) | 61.8 | 0.1 |
| 217 | pit_W30_2025 | ❌ (0) | 49.9 | 0.3 |
| 218 | pit_WCV_2024 | ❌ (0) | 65.2 | 0.2 |
| 219 | pit_IMA_2025 | ❌ (0) | 51.8 | 0.2 |
| 220 | pit_full_0 | ❌ (0) | 55.5 | 0.5 |
| 221 | pit_full_1 | ❌ (0) | 60.0 | 0.2 |
| 222 | pit_full_2 | ❌ (0) | 494.4 | 0.2 |
| 223 | pit_full_3 | ❌ (0) | 49.4 | 0.2 |
| 224 | pit_full_4 | ✅ | 7.9 | 9.2 |
| 225 | scroll_CIS_2024 | ❌ (0) | 34.3 | 0.3 |
| 226 | scroll_SPC_2025 | ❌ (0) | 39.0 | 0.2 |
| 227 | scroll_SPD_2024 | ❌ (0) | 37.9 | 0.2 |
| 228 | scroll_PPC_2025 | ❌ (0) | 31.4 | 0.3 |
| 229 | scroll_OMW_2024 | ❌ (0) | 40.9 | 0.1 |
| 230 | scroll_TRC_2025 | ❌ (0) | 29.0 | 0.1 |
| 231 | scroll_FUH_2024 | ❌ (0) | 34.9 | 0.1 |
| 232 | scroll_FUM_2025 | ❌ (0) | 24.6 | 0.3 |
| 233 | scroll_AAB_2024 | ❌ (0) | 38.2 | 0.1 |
| 234 | scroll_LBP_2025 | ❌ (0) | 23.9 | 0.2 |
| 235 | multi_owner_0 | ❌ (4) | 3.4 | 0.1 |
| 236 | multi_agg_0 | ❌ (5) | 8.2 | 0.1 |
| 237 | count_multi_0 | ❌ (4) | 1.2 | 0.5 |
| 238 | multi_owner_1 | ✅ | 2.3 | 24.4 |
| 239 | multi_agg_1 | ✅ | 1.7 | 19.1 |
| 240 | count_multi_1 | ✅ | 0.7 | 0.4 |
| 241 | multi_owner_2 | ❌ (4) | 2.0 | 0.2 |
| 242 | multi_agg_2 | ❌ (5) | 2.7 | 0.1 |
| 243 | count_multi_2 | ❌ (4) | 0.7 | 0.2 |
| 244 | multi_owner_3 | ❌ (2) | 2.2 | 0.2 |
| 245 | multi_agg_3 | ❌ (3) | 2.7 | 0.3 |
| 246 | count_multi_3 | ❌ (1) | 1.1 | 0.2 |
| 247 | multi_owner_4 | ❌ (2) | 2.4 | 0.2 |
| 248 | multi_agg_4 | ❌ (3) | 3.5 | 0.2 |
| 249 | count_multi_4 | ❌ (1) | 1.5 | 0.1 |
| 250 | multi_owner_5 | ❌ (44) | 2.9 | 2.8 |
| 251 | multi_agg_5 | ❌ (3) | 1.8 | 7.7 |
| 252 | count_multi_5 | ❌ (1) | 1.0 | 1.8 |
| 253 | multi_owner_6 | ✅ | 2.5 | 1.4 |
| 254 | multi_agg_6 | ✅ | 1.4 | 10.3 |
| 255 | count_multi_6 | ✅ | 0.7 | 0.3 |
| 256 | multi_owner_7 | ❌ (4) | 1.9 | 0.2 |
| 257 | multi_agg_7 | ❌ (5) | 1.9 | 0.2 |
| 258 | count_multi_7 | ❌ (4) | 0.9 | 0.1 |
| 259 | autocomplete_00 | ❌ (4) | 4.3 | 0.1 |
| 260 | autocomplete_01 | ❌ (4) | 3.1 | 0.1 |
| 261 | autocomplete_02 | ❌ (4) | 3.5 | 0.1 |
| 262 | autocomplete_03 | ❌ (4) | 6.1 | 0.1 |
| 263 | autocomplete_04 | ❌ (4) | 3.6 | 0.1 |
| 264 | autocomplete_05 | ❌ (4) | 1.5 | 0.1 |
| 265 | autocomplete_06 | ❌ (4) | 2.9 | 0.1 |
| 266 | autocomplete_07 | ❌ (4) | 11.3 | 0.1 |
| 267 | autocomplete_08 | ❌ (4) | 3.0 | 0.1 |
| 268 | autocomplete_09 | ❌ (4) | 2.6 | 0.1 |
| 269 | autocomplete_10 | ❌ (4) | 3.4 | 0.1 |
| 270 | autocomplete_11 | ❌ (4) | 11.1 | 0.1 |
| 271 | autocomplete_12 | ❌ (4) | 2.9 | 0.1 |
| 272 | autocomplete_13 | ❌ (4) | 2.3 | 0.1 |
| 273 | autocomplete_14 | ❌ (4) | 1.2 | 0.1 |
| 274 | autocomplete_15 | ❌ (4) | 0.9 | 0.1 |
| 275 | autocomplete_16 | ❌ (4) | 1.3 | 0.1 |
| 276 | autocomplete_17 | ❌ (4) | 1.7 | 0.1 |
| 277 | autocomplete_18 | ❌ (4) | 4.1 | 0.1 |
| 278 | autocomplete_19 | ❌ (4) | 1.8 | 0.1 |
| 279 | autocomplete_20 | ❌ (4) | 1.3 | 0.1 |
| 280 | autocomplete_21 | ❌ (4) | 0.8 | 0.1 |
| 281 | autocomplete_22 | ❌ (4) | 2.5 | 0.3 |
| 282 | autocomplete_23 | ❌ (4) | 5.2 | 0.1 |
| 283 | autocomplete_24 | ❌ (4) | 6.1 | 0.1 |
| 284 | autocomplete_25 | ❌ (4) | 2.5 | 0.1 |
| 285 | autocomplete_26 | ❌ (4) | 1.0 | 0.1 |
| 286 | autocomplete_27 | ❌ (4) | 1.9 | 0.1 |
| 287 | autocomplete_28 | ❌ (4) | 2.0 | 0.1 |
| 288 | autocomplete_29 | ❌ (4) | 1.1 | 0.1 |
| 289 | autocomplete_30 | ❌ (4) | 1.4 | 0.1 |
| 290 | autocomplete_31 | ❌ (4) | 4.3 | 0.1 |
| 291 | autocomplete_32 | ❌ (4) | 2.6 | 0.1 |
| 292 | autocomplete_33 | ❌ (4) | 1.2 | 0.1 |
| 293 | autocomplete_34 | ❌ (4) | 1.3 | 0.1 |
| 294 | report_sayt_00 | ❌ (4) | 6.2 | 0.1 |
| 295 | report_syn_00 | ❌ (4) | 6.2 | 0.1 |
| 296 | report_sayt_01 | ❌ (4) | 2.7 | 0.1 |
| 297 | report_syn_01 | ❌ (4) | 10.4 | 0.1 |
| 298 | report_sayt_02 | ❌ (4) | 3.7 | 0.1 |
| 299 | report_syn_02 | ❌ (4) | 3.9 | 0.1 |
| 300 | report_sayt_03 | ❌ (4) | 3.1 | 0.1 |
| 301 | report_syn_03 | ❌ (4) | 4.5 | 0.1 |
| 302 | report_sayt_04 | ❌ (4) | 1.9 | 0.1 |
| 303 | report_syn_04 | ❌ (4) | 4.0 | 0.1 |
| 304 | report_sayt_05 | ❌ (4) | 7.2 | 0.1 |
| 305 | report_syn_05 | ❌ (4) | 16.4 | 0.1 |
| 306 | report_sayt_06 | ❌ (4) | 3.3 | 0.1 |
| 307 | report_syn_06 | ❌ (4) | 6.2 | 0.1 |
| 308 | report_sayt_07 | ❌ (4) | 3.8 | 0.1 |
| 309 | report_syn_07 | ❌ (4) | 6.4 | 0.1 |
| 310 | report_sayt_08 | ❌ (4) | 3.3 | 0.1 |
| 311 | report_syn_08 | ❌ (4) | 3.9 | 0.1 |
| 312 | report_sayt_09 | ❌ (4) | 4.7 | 0.1 |
| 313 | report_syn_09 | ❌ (4) | 6.5 | 0.1 |
| 314 | report_sayt_10 | ❌ (4) | 5.8 | 0.1 |
| 315 | report_syn_10 | ❌ (4) | 4.2 | 0.1 |
| 316 | report_sayt_11 | ❌ (4) | 3.1 | 0.1 |
| 317 | report_syn_11 | ❌ (4) | 3.2 | 0.2 |
| 318 | report_sayt_12 | ❌ (4) | 1.8 | 0.1 |
| 319 | report_syn_12 | ❌ (4) | 4.8 | 0.1 |
| 320 | report_sayt_13 | ❌ (4) | 3.6 | 0.1 |
| 321 | report_syn_13 | ❌ (4) | 5.0 | 0.1 |
| 322 | report_sayt_14 | ❌ (4) | 3.8 | 0.1 |
| 323 | report_syn_14 | ❌ (4) | 3.0 | 0.1 |
| 324 | report_sayt_15 | ❌ (4) | 1.9 | 0.1 |
| 325 | report_syn_15 | ❌ (4) | 1.9 | 0.1 |
| 326 | report_sayt_16 | ❌ (4) | 4.9 | 0.1 |
| 327 | report_syn_16 | ❌ (4) | 3.6 | 0.1 |
| 328 | report_sayt_17 | ❌ (4) | 1.5 | 0.1 |
| 329 | report_syn_17 | ❌ (4) | 1.0 | 0.1 |
| 330 | report_sayt_18 | ❌ (4) | 1.1 | 0.1 |
| 331 | report_syn_18 | ❌ (4) | 0.7 | 0.1 |
| 332 | report_sayt_19 | ❌ (4) | 0.7 | 0.1 |
| 333 | report_syn_19 | ❌ (4) | 0.6 | 0.1 |
| 334 | geo_point_box0 | ❌ (4) | 2.7 | 0.1 |
| 335 | geo_shape_box0 | ❌ (4) | 3.1 | 0.1 |
| 336 | geo_point_box1 | ❌ (4) | 2.0 | 0.1 |
| 337 | geo_shape_box1 | ❌ (4) | 1.6 | 0.1 |
| 338 | geo_point_box2 | ✅ | 1.8 | 0.6 |
| 339 | geo_shape_box2 | ✅ | 1.9 | 0.4 |
| 340 | geo_point_box3 | ❌ (4) | 1.0 | 0.1 |
| 341 | geo_shape_box3 | ❌ (4) | 1.1 | 0.1 |
| 342 | geo_point_box4 | ❌ (4) | 1.1 | 0.1 |
| 343 | geo_shape_box4 | ❌ (4) | 0.8 | 0.1 |
| 344 | geo_point_box5 | ✅ | 1.4 | 0.3 |
| 345 | geo_shape_box5 | ✅ | 2.0 | 0.2 |
| 346 | geo_point_box6 | ❌ (4) | 1.7 | 0.1 |
| 347 | geo_shape_box6 | ❌ (4) | 1.5 | 0.1 |
| 348 | geo_point_box7 | ❌ (4) | 2.5 | 0.1 |
| 349 | geo_shape_box7 | ❌ (4) | 3.0 | 0.1 |
| 350 | geo_shape_intersects | ✅ | 5.6 | 1.1 |
| 351 | geo_missing | ✅ | 4.9 | 0.6 |
| 352 | ml_en_match_0 | ❌ (4) | 16.1 | 0.1 |
| 353 | ml_en_phrase_0 | ❌ (4) | 13.3 | 0.1 |
| 354 | ml_en_match_1 | ❌ (4) | 1.9 | 0.1 |
| 355 | ml_en_phrase_1 | ❌ (4) | 1.1 | 0.2 |
| 356 | ml_en_match_2 | ❌ (4) | 2.2 | 0.2 |
| 357 | ml_en_phrase_2 | ❌ (4) | 1.7 | 0.2 |
| 358 | ml_en_icu | ❌ (4) | 1.7 | 0.1 |
| 359 | ml_en_keyword_agg | ✅ | 14.3 | 3128.9 |
| 360 | ml_ru_match_0 | ❌ (4) | 20.1 | 0.4 |
| 361 | ml_ru_phrase_0 | ❌ (4) | 7.4 | 0.2 |
| 362 | ml_ru_match_1 | ❌ (4) | 2.1 | 0.2 |
| 363 | ml_ru_phrase_1 | ❌ (4) | 1.1 | 0.2 |
| 364 | ml_ru_match_2 | ❌ (4) | 2.4 | 0.2 |
| 365 | ml_ru_phrase_2 | ❌ (4) | 1.6 | 0.2 |
| 366 | ml_ru_icu | ❌ (4) | 1.7 | 0.1 |
| 367 | ml_ru_keyword_agg | ✅ | 10.5 | 3025.6 |
| 368 | ml_zh_match_0 | ❌ (4) | 12.4 | 0.2 |
| 369 | ml_zh_phrase_0 | ❌ (4) | 1.9 | 0.2 |
| 370 | ml_zh_match_1 | ❌ (4) | 2.5 | 0.1 |
| 371 | ml_zh_phrase_1 | ❌ (4) | 1.4 | 0.2 |
| 372 | ml_zh_match_2 | ❌ (4) | 3.1 | 0.2 |
| 373 | ml_zh_phrase_2 | ❌ (4) | 2.3 | 0.1 |
| 374 | ml_zh_icu | ❌ (4) | 2.8 | 0.2 |
| 375 | ml_zh_keyword_agg | ✅ | 14.6 | 2941.1 |
| 376 | ml_ja_match_0 | ❌ (4) | 18.6 | 0.4 |
| 377 | ml_ja_phrase_0 | ❌ (4) | 2.2 | 0.3 |
| 378 | ml_ja_match_1 | ❌ (4) | 2.4 | 0.3 |
| 379 | ml_ja_phrase_1 | ❌ (4) | 1.1 | 0.3 |
| 380 | ml_ja_match_2 | ❌ (4) | 1.9 | 0.2 |
| 381 | ml_ja_phrase_2 | ❌ (4) | 2.3 | 0.2 |
| 382 | ml_ja_icu | ❌ (4) | 1.5 | 0.2 |
| 383 | ml_ja_keyword_agg | ✅ | 7.9 | 2943.9 |
| 384 | ml_ko_match_0 | ❌ (4) | 4.2 | 0.4 |
| 385 | ml_ko_phrase_0 | ❌ (4) | 2.0 | 0.3 |
| 386 | ml_ko_match_1 | ❌ (4) | 2.6 | 0.2 |
| 387 | ml_ko_phrase_1 | ❌ (4) | 1.2 | 0.2 |
| 388 | ml_ko_match_2 | ❌ (4) | 2.1 | 0.2 |
| 389 | ml_ko_phrase_2 | ❌ (4) | 1.5 | 0.2 |
| 390 | ml_ko_icu | ❌ (4) | 1.0 | 0.2 |
| 391 | ml_ko_keyword_agg | ✅ | 3.5 | 2919.2 |
| 392 | ml_ar_match_0 | ❌ (4) | 1.8 | 0.5 |
| 393 | ml_ar_phrase_0 | ❌ (4) | 1.5 | 0.4 |
| 394 | ml_ar_match_1 | ❌ (4) | 1.4 | 0.2 |
| 395 | ml_ar_phrase_1 | ❌ (4) | 0.7 | 0.2 |
| 396 | ml_ar_match_2 | ❌ (4) | 1.4 | 0.2 |
| 397 | ml_ar_phrase_2 | ❌ (4) | 1.0 | 0.2 |
| 398 | ml_ar_icu | ❌ (4) | 1.2 | 0.2 |
| 399 | ml_ar_keyword_agg | ✅ | 4.4 | 2940.1 |
| 400 | ml_he_match_0 | ❌ (4) | 2.3 | 0.3 |
| 401 | ml_he_phrase_0 | ❌ (4) | 1.4 | 0.3 |
| 402 | ml_he_match_1 | ❌ (4) | 1.8 | 0.3 |
| 403 | ml_he_phrase_1 | ❌ (4) | 1.0 | 0.3 |
| 404 | ml_he_match_2 | ❌ (4) | 2.5 | 0.2 |
| 405 | ml_he_phrase_2 | ❌ (4) | 1.2 | 0.2 |
| 406 | ml_he_icu | ❌ (4) | 1.0 | 0.2 |
| 407 | ml_he_keyword_agg | ✅ | 4.2 | 2897.5 |
| 408 | ml_hi_match_0 | ❌ (4) | 2.0 | 0.5 |
| 409 | ml_hi_phrase_0 | ❌ (4) | 1.5 | 0.4 |
| 410 | ml_hi_match_1 | ❌ (4) | 2.2 | 0.3 |
| 411 | ml_hi_phrase_1 | ❌ (4) | 0.9 | 0.2 |
| 412 | ml_hi_match_2 | ❌ (4) | 2.0 | 0.4 |
| 413 | ml_hi_phrase_2 | ❌ (4) | 1.6 | 0.2 |
| 414 | ml_hi_icu | ❌ (4) | 1.0 | 0.3 |
| 415 | ml_hi_keyword_agg | ✅ | 5.3 | 3150.5 |
| 416 | ml_th_match_0 | ❌ (4) | 2.3 | 0.5 |
| 417 | ml_th_phrase_0 | ❌ (4) | 1.5 | 0.4 |
| 418 | ml_th_match_1 | ❌ (4) | 2.0 | 0.2 |
| 419 | ml_th_phrase_1 | ❌ (4) | 1.1 | 0.2 |
| 420 | ml_th_match_2 | ❌ (4) | 1.8 | 0.3 |
| 421 | ml_th_phrase_2 | ❌ (4) | 1.2 | 0.2 |
| 422 | ml_th_icu | ❌ (4) | 1.2 | 0.2 |
| 423 | ml_th_keyword_agg | ✅ | 2.8 | 3143.4 |
| 424 | ml_de_match_0 | ❌ (4) | 2.0 | 0.4 |
| 425 | ml_de_phrase_0 | ❌ (4) | 2.1 | 0.3 |
| 426 | ml_de_match_1 | ❌ (4) | 1.3 | 0.3 |
| 427 | ml_de_phrase_1 | ❌ (4) | 1.0 | 0.2 |
| 428 | ml_de_match_2 | ❌ (4) | 1.4 | 0.2 |
| 429 | ml_de_phrase_2 | ❌ (4) | 1.2 | 0.2 |
| 430 | ml_de_icu | ❌ (4) | 1.2 | 0.2 |
| 431 | ml_de_keyword_agg | ✅ | 3.1 | 2909.8 |
| 432 | ml_es_match_0 | ❌ (4) | 2.1 | 0.4 |
| 433 | ml_es_phrase_0 | ❌ (4) | 1.8 | 0.4 |
| 434 | ml_es_match_1 | ❌ (4) | 1.9 | 0.3 |
| 435 | ml_es_phrase_1 | ❌ (4) | 1.0 | 0.2 |
| 436 | ml_es_match_2 | ❌ (4) | 2.3 | 0.2 |
| 437 | ml_es_phrase_2 | ❌ (4) | 1.3 | 0.2 |
| 438 | ml_es_icu | ❌ (4) | 1.1 | 0.1 |
| 439 | ml_es_keyword_agg | ✅ | 3.0 | 2888.4 |
| 440 | ml_tr_match_0 | ❌ (4) | 2.3 | 0.3 |
| 441 | ml_tr_phrase_0 | ❌ (4) | 1.3 | 0.2 |
| 442 | ml_tr_match_1 | ❌ (4) | 1.4 | 0.2 |
| 443 | ml_tr_phrase_1 | ❌ (4) | 1.0 | 0.2 |
| 444 | ml_tr_match_2 | ❌ (4) | 1.9 | 0.2 |
| 445 | ml_tr_phrase_2 | ❌ (4) | 1.5 | 0.2 |
| 446 | ml_tr_icu | ❌ (4) | 1.2 | 0.1 |
| 447 | ml_tr_keyword_agg | ✅ | 2.9 | 2970.2 |
| 448 | ml_mixed_match_0 | ❌ (4) | 2.2 | 0.5 |
| 449 | ml_mixed_phrase_0 | ❌ (4) | 0.9 | 0.5 |
| 450 | ml_mixed_match_1 | ❌ (4) | 1.8 | 0.3 |
| 451 | ml_mixed_phrase_1 | ❌ (4) | 0.7 | 0.2 |
| 452 | ml_mixed_match_2 | ❌ (4) | 1.6 | 0.2 |
| 453 | ml_mixed_phrase_2 | ❌ (4) | 0.8 | 0.2 |
| 454 | ml_mixed_icu | ❌ (4) | 1.1 | 0.2 |
| 455 | ml_mixed_keyword_agg | ✅ | 2.7 | 2921.7 |
| 456 | ml_all_0 | ❌ (4) | 3.2 | 0.4 |
| 457 | ml_all_1 | ❌ (4) | 1.8 | 0.3 |
| 458 | ml_all_2 | ❌ (4) | 1.7 | 0.2 |
| 459 | ml_all_3 | ❌ (4) | 2.2 | 0.2 |
| 460 | ml_all_4 | ❌ (4) | 1.1 | 0.2 |
| 461 | ml_all_5 | ❌ (4) | 1.9 | 0.2 |
| 462 | edge_special_00 | ✅ | 4.0 | 2.3 |
| 463 | edge_special_01 | ✅ | 1.6 | 1.1 |
| 464 | edge_special_02 | ✅ | 1.3 | 0.6 |
| 465 | edge_special_03 | ✅ | 1.3 | 0.9 |
| 466 | edge_special_04 | ✅ | 1.4 | 1.4 |
| 467 | edge_special_05 | ✅ | 2.8 | 0.5 |
| 468 | edge_special_06 | ✅ | 1.7 | 0.9 |
| 469 | edge_special_07 | ✅ | 1.6 | 1.3 |
| 470 | edge_special_08 | ✅ | 1.5 | 0.4 |
| 471 | edge_special_09 | ✅ | 1.3 | 0.5 |
| 472 | edge_special_10 | ✅ | 1.4 | 0.6 |
| 473 | edge_special_11 | ✅ | 1.4 | 0.5 |
| 474 | edge_special_12 | ✅ | 1.5 | 0.4 |
| 475 | edge_special_13 | ✅ | 1.3 | 0.4 |
| 476 | edge_special_14 | ✅ | 1.2 | 0.6 |
| 477 | edge_nulls_0 | ❌ (4) | 11.6 | 0.2 |
| 478 | edge_ties_0 | ❌ (4) | 8.9 | 0.3 |
| 479 | edge_nulls_1 | ❌ (4) | 2.5 | 0.2 |
| 480 | edge_ties_1 | ❌ (4) | 1.3 | 0.2 |
| 481 | edge_nulls_2 | ❌ (4) | 1.0 | 0.1 |
| 482 | edge_ties_2 | ❌ (4) | 0.9 | 0.2 |
| 483 | edge_nulls_3 | ❌ (4) | 2.0 | 0.2 |
| 484 | edge_ties_3 | ❌ (4) | 1.7 | 0.1 |
| 485 | edge_nulls_4 | ❌ (4) | 2.0 | 0.1 |
| 486 | edge_ties_4 | ❌ (4) | 5.3 | 0.1 |
| 487 | edge_value_0 | ✅ | 2.2 | 4.5 |
| 488 | edge_value_1 | ✅ | 1.9 | 1.1 |
| 489 | edge_value_2 | ✅ | 1.8 | 1.2 |
| 490 | edge_value_3 | ✅ | 1.4 | 0.4 |
| 491 | edge_value_4 | ✅ | 1.0 | 0.4 |
| 492 | edge_value_5 | ✅ | 1.1 | 0.7 |
| 493 | edge_value_6 | ✅ | 1.0 | 1.1 |
| 494 | edge_long_string_match | ❌ (4) | 1.6 | 0.2 |
| 495 | edge_size0 | ❌ (4) | 0.6 | 0.1 |
| 496 | edge_from_beyond | ❌ (4) | 8.4 | 0.2 |
| 497 | edge_no_hits | ✅ | 2.0 | 0.8 |
| 498 | count_all | ❌ (1) | 1.6 | 0.4 |
