# 数据字典（Schema v1）

下表的“来源字段”是原始 CSV 的标题，不表示已获得官方代码表。`TEXT` 会去除首尾空格，空白转 `NULL`；`INTEGER` 中已核对的 `X` 类占位符仅在年龄、车辆年份、乘员等指定字段转 `NULL`。三张明细表的 `source_file_id` 和 `source_row` 用于追溯。

## 表清单与更新频率

| 表/视图 | 每行表示 | 主键或粒度 | 数据来源 | 更新频率 |
| --- | --- | --- | --- | --- |
| `crash` | 一起事故 | `report_id` | Data.SA `*_DATA_SA_Crash.csv` | 官方新版经审核后；历史快照不覆写 |
| `unit` | 一起事故中的一个参与单元 | `report_id, unit_number` | Data.SA `*_DATA_SA_Units.csv` | 与事故同批 |
| `casualty` | 一个参与单元中的一条伤亡记录 | `report_id, unit_number, casualty_number` | Data.SA `*_DATA_SA_Casualty.csv` | 与事故同批 |
| `source_file` | 一份入库 CSV | `file_id` | ETL 文件清单 | 每次建库 |
| `monthly_crashes` | 年、月、昼夜、严重度组合 | 四个分组字段（可含空值） | `crash` 聚合 | 与事故快照同步 |

## `crash`：事故

| 字段 | 类型 | 来源字段或含义 |
| --- | --- | --- |
| `report_id` | TEXT | `REPORT_ID`；完整保留发布方编号 |
| `stats_area` | TEXT | `Stats Area`；统计区域分类 |
| `suburb` | TEXT | `Suburb`；事故所在片区 |
| `postcode` | TEXT | `Postcode`；事故地点邮编，非数值指标 |
| `lga_name` | TEXT | `LGA Name`；地方政府辖区原标签，不当稳定跨年 ID |
| `total_units` | INTEGER | `Total Units`；参与单元数 |
| `total_casualties` | INTEGER | `Total Cas`；伤亡总人数 |
| `total_fatalities` | INTEGER | `Total Fats`；死亡人数 |
| `total_serious_injuries` | INTEGER | `Total SI`；重伤人数 |
| `total_minor_injuries` | INTEGER | `Total MI`；轻伤人数 |
| `crash_year` | INTEGER | `Year`；事故年，不是发布年 |
| `crash_month` | INTEGER | `Month`；英文月份转 1–12 |
| `weekday` | TEXT | `Day`；星期，不是日期中的日 |
| `crash_time` | TEXT | `Time`；当地时间 `HH:MM:SS` |
| `crash_datetime_local` | TEXT | `Crash Date Time`；存在时转 ISO 当地日期和时间，不补造 |
| `crash_hour` | INTEGER | 从 `crash_time` 派生；0–23，未提供则为空 |
| `area_speed` | INTEGER | `Area Speed`；源表区域限速，不是车速 |
| `position_type` | TEXT | `Position Type`；道路位置类型 |
| `horizontal_alignment` | TEXT | `Horizontal Align`；道路平面线形 |
| `vertical_alignment` | TEXT | `Vertical Align`；道路纵向线形 |
| `other_feature` | TEXT | `Other Feat`；其他现场特征 |
| `road_surface` | TEXT | `Road Surface`；路面类型 |
| `moisture_condition` | TEXT | `Moisture Cond`；路面潮湿情况 |
| `weather_condition` | TEXT | `Weather Cond`；天气 |
| `day_night` | TEXT | `DayNight`；源表昼夜分类，不凭小时替换 |
| `crash_type` | TEXT | `Crash Type`；事故类型 |
| `unit_responsible` | TEXT | `Unit Resp`；源表责任单元字段，非独立判责结论 |
| `entity_code` | TEXT | `Entity Code`；原实体分类码，释义待官方字典确认 |
| `csef_severity` | TEXT | `CSEF Severity`；事故级标签（`PDO` 财损、`MI` 轻伤、`SI` 重伤、`Fatal` 死亡） |
| `traffic_controls` | TEXT | `Traffic Ctrls`；交通控制设施或状态标签 |
| `dui_involved` | TEXT | `DUI Involved`；源表酒精/DUI 标记，空白不转为否 |
| `drugs_involved` | TEXT | `Drugs Involved`；源表涉药标记，空白不转为否 |
| `location_x` | REAL | `ACCLOC_X`；源 X 坐标，坐标基准待查 |
| `location_y` | REAL | `ACCLOC_Y`；源 Y 坐标，坐标基准待查 |
| `unique_location` | TEXT | `UNIQUE_LOC`；源地点标识，不是事故主键 |

## `unit`：参与单元

| 字段 | 类型 | 来源字段或含义 |
| --- | --- | --- |
| `report_id` | TEXT | `REPORT_ID`；关联事故 |
| `unit_number` | TEXT | `Unit No`；事故内编号，规范掉前导零以便关联 |
| `unit_casualties` | INTEGER | `No Of Cas`；该单元伤亡记录数 |
| `vehicle_registration_state` | TEXT | `Veh Reg State`；车辆登记州/地区 |
| `unit_type` | TEXT | `Unit Type`；参与单元类别 |
| `vehicle_year` | INTEGER | `Veh Year`；源车辆年份 |
| `direction_of_travel` | TEXT | `Direction Of Travel`；行驶方向 |
| `sex` | TEXT | `Sex`；源单元关联人员性别标签 |
| `age` | INTEGER | `Age`；源单元关联人员年龄 |
| `licence_state` | TEXT | `Lic State`；驾驶执照签发州/地区 |
| `licence_class` | TEXT | `Licence Class`；驾照类别 |
| `licence_type` | TEXT | `Licence Type`；驾照类型 |
| `towing` | TEXT | `Towing`；源拖挂或牵引字段，码值释义待核 |
| `unit_movement` | TEXT | `Unit Movement`；单元运动或操作记录 |
| `number_occupants` | INTEGER | `Number Occupants`；乘员人数 |
| `postcode` | TEXT | `Postcode`；单元级邮编，不与事故地点邮编互换 |
| `rollover` | TEXT | `Rollover`；翻滚标记 |
| `fire` | TEXT | `Fire`；起火标记 |

## `casualty`：伤亡记录

| 字段 | 类型 | 来源字段或含义 |
| --- | --- | --- |
| `report_id` | TEXT | `REPORT_ID`；与单元复合关联 |
| `unit_number` | TEXT | `UND_UNIT_NUMBER`；对应单元编号，规范掉前导零 |
| `casualty_number` | TEXT | `CASUALTY_NUMBER`；单元内伤亡序号，不是个人身份 ID |
| `casualty_type` | TEXT | `Casualty Type`；驾驶员、乘客等伤亡者类型 |
| `sex` | TEXT | `Sex`；伤亡者性别标签 |
| `age` | INTEGER | `AGE`；伤亡者年龄 |
| `position_in_vehicle` | TEXT | `Position In Veh`；车内位置 |
| `thrown_out` | TEXT | `Thrown Out`；是否被抛出，保留源标签 |
| `injury_extent` | TEXT | `Injury Extent`；个人伤害程度，不是事故级严重度 |
| `seat_belt` | TEXT | `Seat Belt`；安全带情况 |
| `helmet` | TEXT | `Helmet`；头盔情况 |
| `hospital` | TEXT | `Hospital`；源医院相关字段，正式释义待确认 |

## 追溯字段与汇总视图

| 所在表 | 字段 | 类型 | 含义 |
| --- | --- | --- | --- |
| 三张明细表 | `source_file_id` | INTEGER | 对应 `source_file.file_id` |
| 三张明细表 | `source_row` | INTEGER | CSV 中数据记录序号；首条数据记为 2，未必等于物理行号 |
| `source_file` | `file_id` | INTEGER | 快照内文件主键 |
| `source_file` | `relative_path` | TEXT | 相对输入目录的文件路径 |
| `source_file` | `target_table` | TEXT | 入库目标表 |
| `source_file` | `sha256` | TEXT | 输入原始字节的 SHA-256 |
| `source_file` | `row_count` | INTEGER | 此文件入库记录数 |
| `monthly_crashes` | `crash_year`, `crash_month`, `day_night`, `csef_severity` | INTEGER, INTEGER, TEXT, TEXT | 来自 `crash` 的四个分组字段 |
| `monthly_crashes` | `crash_count` | INTEGER | 每组事故行数 |
| `monthly_crashes` | `casualty_count`, `fatality_count`, `serious_injury_count`, `minor_injury_count` | INTEGER | 每组对应人数之和 |
