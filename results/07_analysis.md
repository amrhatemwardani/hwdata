
### KPIs

```
                                                           kpi  value
                      KPI1 Overall fail rate (Fail / gradable) 0.2243
                                KPI2 Pass-with-conditions rate 0.1723
                             KPI3 High-risk (Risk 1) fail rate 0.2184
                   KPI4 Avg violations per inspection (failed) 6.2500
                  KPI4b Avg violations per inspection (passed) 2.3900
KPI5 Share of gradable inspections with >=1 critical violation 0.2523
        KPI6 No-entry / out-of-business rate (all inspections) 0.0455
                    KPI7 Quarantined share of ingested records 0.0000
```

### Fail rate by year

```
 inspection_year     n  fails  fail_rate
            2010 18068   4503     0.2591
            2011 18747   4355     0.2477
            2012 18866   3642     0.2274
            2013 20947   3349     0.1962
            2014 21540   3719     0.1997
            2015 20911   3607     0.2016
            2016 22818   4298     0.2164
            2017 21587   4121     0.2228
            2018 17191   3318     0.2234
            2019 19052   3612     0.2241
            2020 15123   2935     0.2329
            2021 15868   3035     0.2310
            2022 16936   3554     0.2488
            2023 18261   3835     0.2488
            2024 19228   3481     0.2176
            2025 19205   3391     0.2111
            2026 15666   2850     0.2152
```

### Fail rate by calendar month (seasonality)

```
 inspection_month  fail_rate
                1     0.2238
                2     0.2246
                3     0.2199
                4     0.2233
                5     0.2183
                6     0.2271
                7     0.2326
                8     0.2398
                9     0.2344
               10     0.2285
               11     0.2141
               12     0.2000
```

### Outcomes by risk level

```
risk_label      n  fail_rate  avg_violations
       Low  24755     0.2903            1.91
    Medium  56629     0.2251            2.92
      High 238449     0.2184            3.44
```

### Highest fail rate by facility type (n >= 1000)

```
   facility_type_std      n  fail_rate
             Unknown   5368     0.5296
              Liquor   1428     0.3657
Mobile Food Preparer   1337     0.2781
       Grocery Store  38592     0.2610
      Long Term Care   2464     0.2472
              Bakery   4620     0.2458
              School  20426     0.2227
          Restaurant 217546     0.2171
             Daycare   8609     0.2137
            Catering   1982     0.1863
```

### Highest fail rate by ZIP (n >= 500)

```
  zip  inspections  fails  fail_rate
60619         6331   1600     0.2971
60628         5674   1392     0.2836
60620         6014   1474     0.2824
60651         4705   1079     0.2819
60636         3704    869     0.2789
60621         2813    652     0.2764
60644         3856    897     0.2716
60624         3440    780     0.2706
60639         8566   1929     0.2657
60623         7443   1687     0.2639
```

### Overall results distribution

```
              result      n   pct
                Pass 165705 51.78
                Fail  61605 19.25
Pass with Conditions  47321 14.79
     Out Of Business  26123  8.16
            No Entry  14468  4.52
           Not Ready   4696  1.47
Business Not Located     96  0.03
```

### Top 10 most-cited violations

```
 violation_code violation_category                                                  description  inspections_with_violation  failed_inspections_with_violation  share_of_failed_inspections  fail_rate_when_cited
             38              Minor VENTILATION: ROOMS AND EQUIPMENT VENTED AS REQUIRED: PLUMBIN                       73975                              28439                       0.4616                0.3844
             34              Minor                   PLANT FOOD PROPERLY COOKED FOR HOT HOLDING                       70781                              19046                       0.3092                0.2691
             33              Minor PROPER COOLING METHODS USED; ADEQUATE EQUIPMENT FOR TEMPERAT                       66852                              18769                       0.3047                0.2808
             35              Minor WALLS, CEILINGS, ATTACHED EQUIPMENT CONSTRUCTED PER CODE: GO                       64925                              18285                       0.2968                0.2816
             55              Minor            PHYSICAL FACILITIES INSTALLED, MAINTAINED & CLEAN                       58611                              17055                       0.2768                0.2910
             32              Minor         VARIANCE OBTAINED FOR SPECIALIZED PROCESSING METHODS                       53672                              14735                       0.2392                0.2745
             41              Minor                        WIPING CLOTHS: PROPERLY USED & STORED                       40395                              13080                       0.2123                0.3238
             36              Minor                             THERMOMETERS PROVIDED & ACCURATE                       35542                              12094                       0.1963                0.3403
             47              Minor FOOD & NON-FOOD CONTACT SURFACES CLEANABLE, PROPERLY DESIGNE                       30961                               9236                       0.1499                0.2983
             49              Minor                         NON-FOOD/FOOD CONTACT SURFACES CLEAN                       29330                               9695                       0.1574                0.3305
```

### Violations most associated with failure (n >= 1000)

```
 violation_code                                           description  inspections_with_violation  fail_rate_when_cited
             18                    PROPER COOKING TIME & TEMPERATURES                       16983                0.9667
             26  PASTEURIZED FOODS USED; PROHIBITED FOODS NOT OFFERED                        1440                0.9243
             24 TIME AS A PUBLIC HEALTH CONTROL; PROCEDURES & RECORDS                        3327                0.9131
             19           PROPER REHEATING PROCEDURES FOR HOT HOLDING                        4349                0.9016
             59      PREVIOUS PRIORITY FOUNDATION VIOLATION CORRECTED                        1901                0.8848
             29        PREVIOUS MINOR VIOLATION(S) CORRECTED 7-42-090                        6962                0.8516
             50         HOT & COLD WATER AVAILABLE; ADEQUATE PRESSURE                        1523                0.7899
             11                    FOOD OBTAINED FROM APPROVED SOURCE                        3778                0.7779
             60                     PREVIOUS CORE VIOLATION CORRECTED                        6714                0.7531
              9    WATER SOURCE: SAFE, HOT & COLD UNDER CITY PRESSURE                        2314                0.7126
```

### Violation pairs that co-occur most in failed inspections

```
 code_a  code_b  together
     38      55     22653
     47      55     20041
     10      55     17858
     49      55     17399
     34      35     14116
     33      34     13401
     55      56     13201
     51      55     12784
     33      35     12223
     18      34     11717
```
