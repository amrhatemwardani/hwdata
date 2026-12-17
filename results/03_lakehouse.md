
### Schema: bronze

```
root
 |-- inspection_id: integer (nullable = true)
 |-- dba_name: string (nullable = true)
 |-- aka_name: string (nullable = true)
 |-- license_no: long (nullable = true)
 |-- facility_type: string (nullable = true)
 |-- risk: string (nullable = true)
 |-- address: string (nullable = true)
 |-- city: string (nullable = true)
 |-- state: string (nullable = true)
 |-- zip: string (nullable = true)
 |-- inspection_date: string (nullable = true)
 |-- inspection_type: string (nullable = true)
 |-- results: string (nullable = true)
 |-- violations: string (nullable = true)
 |-- latitude: double (nullable = true)
 |-- longitude: double (nullable = true)
 |-- location: string (nullable = true)
 |-- inspection_date_parsed: date (nullable = true)
 |-- inspection_year: integer (nullable = true)
 |-- _batch_id: integer (nullable = true)
 |-- _ingest_ts: timestamp (nullable = true)
 |-- _source_file: string (nullable = true)

```

### Schema: silver

```
root
 |-- inspection_id: integer (nullable = true)
 |-- dba_name: string (nullable = true)
 |-- aka_name: string (nullable = true)
 |-- license_no: long (nullable = true)
 |-- facility_type_raw: string (nullable = true)
 |-- facility_type_std: string (nullable = true)
 |-- risk_level: integer (nullable = true)
 |-- risk_label: string (nullable = true)
 |-- address: string (nullable = true)
 |-- city: string (nullable = true)
 |-- state: string (nullable = true)
 |-- zip: string (nullable = true)
 |-- inspection_date: date (nullable = true)
 |-- inspection_date_raw: string (nullable = true)
 |-- inspection_year: integer (nullable = true)
 |-- inspection_month: integer (nullable = true)
 |-- inspection_type: string (nullable = true)
 |-- result: string (nullable = true)
 |-- latitude: double (nullable = true)
 |-- longitude: double (nullable = true)
 |-- _batch_id: integer (nullable = true)
 |-- _ingest_ts: timestamp (nullable = true)
 |-- is_fail: integer (nullable = true)
 |-- is_gradable: integer (nullable = true)
 |-- violation_count: integer (nullable = true)

```

### Schema: silver_violations

```
root
 |-- inspection_id: integer (nullable = true)
 |-- inspection_date: date (nullable = true)
 |-- inspection_year: integer (nullable = true)
 |-- _batch_id: integer (nullable = true)
 |-- violation_seq: integer (nullable = true)
 |-- violation_code: integer (nullable = true)
 |-- violation_desc: string (nullable = true)
 |-- violation_comment: string (nullable = true)
 |-- violation_category: string (nullable = true)

```

### Schema: quarantine

```
root
 |-- inspection_id: integer (nullable = true)
 |-- dba_name: string (nullable = true)
 |-- aka_name: string (nullable = true)
 |-- license_no: long (nullable = true)
 |-- facility_type_raw: string (nullable = true)
 |-- facility_type_std: string (nullable = true)
 |-- risk_level: integer (nullable = true)
 |-- risk_label: string (nullable = true)
 |-- address: string (nullable = true)
 |-- city: string (nullable = true)
 |-- state: string (nullable = true)
 |-- zip: string (nullable = true)
 |-- inspection_date: date (nullable = true)
 |-- inspection_date_raw: string (nullable = true)
 |-- inspection_year: integer (nullable = true)
 |-- inspection_month: integer (nullable = true)
 |-- inspection_type: string (nullable = true)
 |-- result: string (nullable = true)
 |-- latitude: double (nullable = true)
 |-- longitude: double (nullable = true)
 |-- _batch_id: integer (nullable = true)
 |-- _ingest_ts: timestamp (nullable = true)
 |-- _failed_rules: string (nullable = true)

```

### Silver sample

```
 inspection_id                          dba_name                          aka_name  license_no               facility_type_raw facility_type_std  risk_level risk_label               address    city state   zip inspection_date inspection_date_raw  inspection_year  inspection_month inspection_type               result  latitude  longitude  _batch_id                 _ingest_ts  is_fail  is_gradable  violation_count
         88639                          7-Eleven                          7-Eleven     1595921                   Grocery Store     Grocery Store           2     Medium  4859 N MILWAUKEE AVE CHICAGO    IL 60630      2011-01-13          01/13/2011             2011                 1         Canvass                 Pass 41.969394 -87.761887          1 2026-12-17 18:19:43.476705        0            1                4
         88649                Mayfair Restaurant                Mayfair Restaurant     2027275                      Restaurant        Restaurant           1       High   4461 W Lawrence AVE CHICAGO    IL 60630      2011-01-20          01/20/2011             2011                 1       Complaint                 Pass 41.967997 -87.740311          1 2026-12-17 18:19:43.476705        0            1                6
         88727                           TOP DOG                           TOP DOG       52008                      Restaurant        Restaurant           1       High  6005 N SAUGANASH AVE CHICAGO    IL 60646      2011-03-23          03/23/2011             2011                 3         Canvass                 Pass 41.990266 -87.732997          1 2026-12-17 18:19:43.476705        0            1                6
         88734                  CORNER SHOP INC.                       CORNER SHOP     1969213                      Restaurant        Restaurant           1       High   4037 W LAWRENCE AVE CHICAGO    IL 60630      2011-03-28          03/28/2011             2011                 3         Canvass                 Pass 41.968115 -87.729554          1 2026-12-17 18:19:43.476705        0            1                5
         88738            JEWEL FOOD STORE #3477            JEWEL FOOD STORE #3477        1372                   Grocery Store     Grocery Store           1       High 4734 N CUMBERLAND AVE CHICAGO    IL 60656      2011-03-29          03/29/2011             2011                 3         Canvass                 Pass 41.966011 -87.836831          1 2026-12-17 18:19:43.476705        0            1                7
         88743           Beard Elementary School           Beard Elementary School       30051                          School            School           1       High 6445 W Strong (4932N) CHICAGO    IL 60656      2011-03-31          03/31/2011             2011                 3         Canvass                 Pass 41.970097 -87.789637          1 2026-12-17 18:19:43.476705        0            1                5
        114752 DOWNTOWN CHILDRENS LEARNING PLACE DOWNTOWN CHILDRENS LEARNING PLACE     1573654 Daycare Above and Under 2 Years           Daycare           1       High      400 N MCCLURG CT CHICAGO    IL 60611      2011-01-24          01/24/2011             2011                 1         License                 Pass 41.889118 -87.617755          1 2026-12-17 18:19:43.476705        0            1                0
        114779            Lou Malnati's Pizzeria            Lou Malnati's Pizzeria     1909010                      Restaurant        Restaurant           1       High        805 S State ST CHICAGO    IL 60605      2011-02-24          02/24/2011             2011                 2     Tag Removal Pass with Conditions 41.871699 -87.627376          1 2026-12-17 18:19:43.476705        0            1                0
        114813                     DUNKIN DONUTS                     DUNKIN DONUTS     2020847                      Restaurant        Restaurant           2     Medium   220 W WASHINGTON ST CHICAGO    IL 60606      2011-03-14          03/14/2011             2011                 3         Canvass                 Pass 41.883319 -87.634491          1 2026-12-17 18:19:43.476705        0            1                3
        114850                           PAZZO'S                           PAZZO'S     1092264                      Restaurant        Restaurant           1       High       311 S WACKER DR CHICAGO    IL 60606      2011-03-29          03/29/2011             2011                 3         Canvass                 Pass 41.877792 -87.636524          1 2026-12-17 18:19:43.476705        0            1                5
```

### Silver violations sample

```
 inspection_id inspection_date  inspection_year  _batch_id  violation_seq  violation_code                                                                                                       violation_desc                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  violation_comment violation_category
        517684      2012-01-09             2012          1              0               4                          SOURCE OF CROSS CONTAMINATION CONTROLLED I.E. CUTTING BOARDS, FOOD  HANDLERS, UTENSILS, ETC                                                                    All food shall be protected from contamination and the elements, and so shall all food equipment, containers, utensils, food contact surfaces and devices, and vehicles. OBSERVED DURING INSPECTION EMPLOYEE USING DIRTY WIPING CLOTH TO WIPE OFF KNIFE USED CUTTING RAW FISH THEN WIPE CUTTING BOARD AND HANDS WITH SAME CLOTH. REVIEWED WITH PENDING CERTIFIED MANAGER POSSIBLE MEANS OF CROSS-CONTAMINATION. KNIVES AND CUTTING BOARD CLEANED AND SANITIZED.           Critical
        517684      2012-01-09             2012          1              1               8                SANITIZING RINSE FOR EQUIPMENT AND UTENSILS:  CLEAN, PROPER TEMPERATURE, CONCENTRATION, EXPOSURE TIME Equipment and utensils should get proper exposure to the sanitizing solution during the rinse cycle.  Bactericidal treatment shall consist of exposure of all dish and utensil surfaces to a rinse of clean water at a temperature of not less than 180F. OBSERVED DURING INSPECTION EMPLOYEE WASHING DISHES IN THREE COMPARTMENT SINK WITHOUT SANITIZING. SINK NOT PROPERLY SET WITH SANITIZING OR RINSE COMPARTMENTS. DEMONSTRATED PROPER SET UP OF THREE COMPARTMENT SINK TO WASH, RINSE AND SANITIZE WITH CHLORINE TO 100 PPM.           Critical
        517684      2012-01-09             2012          1              2              31            CLEAN MULTI-USE UTENSILS AND SINGLE SERVICE ARTICLES PROPERLY STORED: NO REUSE OF SINGLE SERVICE ARTICLES                                                                                                                                                                                                                                                                Containers and utensils shall be inverted, covered, or otherwise protected from contamination until used.  All single-service drinking straws and containers shall be discarded immediately after use. MUST NOT STORE TO GO CONTAINERS OR NAPKINS IN MENS WASHROOM.              Minor
        517684      2012-01-09             2012          1              3              32                                     FOOD AND NON-FOOD CONTACT SURFACES PROPERLY DESIGNED, CONSTRUCTED AND MAINTAINED                                                                                                                                                                                                                                                    All food and non-food contact equipment and utensils shall be smooth, easily cleanable, and durable, and shall be in good repair. MUST NOT USE TIN FOIL AS LINER FOR EQUIPMENT OR ELECTRICAL PIPING ON COOKS LINE.  CLOTH CURTAINS TO FOOD PREP SOILED AND STAINED. MUST CLEAN.              Minor
        517684      2012-01-09             2012          1              4              33                                      FOOD AND NON-FOOD CONTACT EQUIPMENT UTENSILS CLEAN, FREE OF ABRASIVE DETERGENTS                                                                                                                                                                                                                                                                                                   All food and non-food contact surfaces of equipment and all food storage utensils shall be thoroughly cleaned and sanitized daily. EXTERIOR ALL COOKS LINE EQUIPMENT DIRTY WITH GREASE AND FOOD DEBRIS. MUST CLEAN AND MAINTAIN.              Minor
        517684      2012-01-09             2012          1              5              34                FLOORS: CONSTRUCTED PER CODE, CLEANED, GOOD REPAIR, COVING INSTALLED, DUST-LESS CLEANING METHODS USED                                                                                                                                                                                                                                                                                                                                The floors shall be constructed per code, be smooth and easily cleaned, and be kept clean and in good repair. FLOORS THROUGHOUT ENTIRE ESTABLISHMENT WITH DIRT AND DEBRIS. MUST CLEAN AND MAINTAIN.              Minor
        517684      2012-01-09             2012          1              6              35 WALLS, CEILINGS, ATTACHED EQUIPMENT CONSTRUCTED PER CODE: GOOD REPAIR, SURFACES CLEAN AND DUST-LESS CLEANING METHODS                                                                                                                                                                                                                                                                                             The walls and ceilings shall be in good repair and easily cleaned. WALLS IN BOTH WASHROOMS IN POOR REPAIR WITH PEELING RUBBER SEALS ON BASEBOARDS. MUST REPAIR.  EXCESSIVE FOOD SPLATTER ON WALLS IN FRONT SUSHI BAR AREA. MUST CLEAN.              Minor
        517684      2012-01-09             2012          1              7              43                                                          FOOD (ICE) DISPENSING UTENSILS, WASH CLOTHS PROPERLY STORED                                                                                                                                                                                                                                                                                                          Between uses and during storage ice dispensing utensils and ice receptacles shall be stored in a way that protects them from contamination. WIPING CLOTHS MUST BE STORED IN A CLEAN CONTAINER WITH A SANITIZING SOLUTION.              Minor
        517711      2012-01-26             2012          1              0              30                                     FOOD IN ORIGINAL CONTAINER, PROPERLY LABELED: CUSTOMER ADVISORY POSTED AS NEEDED                                                                                                                                                                                                                                                                                                                                                                                        All food not stored in the original container shall be stored in properly labeled containers. ALL PREPARED FOODS MUST BE LABELED AND DATED.              Minor
        517711      2012-01-26             2012          1              1              31            CLEAN MULTI-USE UTENSILS AND SINGLE SERVICE ARTICLES PROPERLY STORED: NO REUSE OF SINGLE SERVICE ARTICLES                                                                                                                                                            Containers and utensils shall be inverted, covered, or otherwise protected from contamination until used.  All single-service drinking straws and containers shall be discarded immediately after use. KNIVES FOUND IMPROPERLY STORED BETWEEN PREP COOLERS. MUST PROVIDE PROPER KNIFE HOLDER.  MUST PROVIDE PROPER FOOD SCOOPS WITH HANDLES FOR INSIDE FOOD CONTAINERS.              Minor
```

### Data quality results

```
 _batch_id                            rule severity  failed_rows  total_rows
         1 duplicate_inspection_id_removed     hard            0      180675
         1           inspection_date_valid     hard            0      180675
         1          inspection_id_not_null     hard            0      180675
         1             result_in_known_set     hard            0      180675
         1                 result_not_null     hard            0      180675
         1             facility_type_known     soft         4631      180675
         1         geo_inside_chicago_bbox     soft          590      180675
         1                      risk_known     soft           77      180675
         1                     state_is_IL     soft           24      180675
         1              zip_valid_5_digits     soft           34      180675
```

### Quarantine review (failed rules, counts)

```
Empty DataFrame
Columns: [_failed_rules, count]
Index: []
```

### Quarantine sample

```
Empty DataFrame
Columns: [inspection_id, inspection_date_raw, result, _failed_rules]
Index: []
```

### Batch statistics

```
{'input_rows': 180675, 'quarantined': 0, 'duplicates_removed': 0, 'silver_rows_in_batch': 180675, 'batch_id': 1, 'batch_name': 'initial', 'seconds': 615.99, 'bronze_total': 180675, 'silver_total': 180675, 'silver_distinct_ids': 180675, 'quarantine_total': 0}
```
