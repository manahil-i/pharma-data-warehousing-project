# Enterprise 360 – DAX measures

All measures live in the table `_Measures` and read the ONE fact table `fact_inventory_360` (directly or through its
three dimensions), so every slicer – Dates, Warehouse, Storage – changes every visual.

* **On the last day** measures use `VAR d = MAX ( dim_date[date] )` = the last day of the selected dates (or of the month on a
  month axis). This is why the stock status follows the date slider.
* **Period** measures (sales, demand, deliveries, hours out of range) add up every selected day.

| # | Measure | Format | DAX |
|---|---|---|---|
| 1 | Last Day | d mmm yyyy | `MAX ( dim_date[date] )` |
| 2 | Data As Of |  | `IF ( ISBLANK ( MAX ( refresh_info[as_of_date] ) ), "No data yet", "data up to " & FORMAT ( MAX ( refresh_info[as_of_date] ), "d mmm yyyy" ) )` |
| 3 | Refreshed At |  | `FORMAT ( MAX ( refresh_info[published_at] ) + TIME ( 5, 0, 0 ), "d mmm yyyy, hh:mm" ) & " PKT"` |
| 4 | Page Subtitle |  | `"Stock status on " & FORMAT ( [Last Day], "d mmm yyyy" ) & " (last selected day) · sales, deliveries and sensors for the whole period · " & [Data As Of] & " · refreshed " & [Refreshed At]` |
| 5 | Action Subtitle |  | `"What to do on " & FORMAT ( [Last Day], "d mmm yyyy" ) & " · click one row, then press the button · " & [Data As Of]` |
| 6 | Neutral Colour |  | `"#5E4B85"` |
| 7 | Stock on Hand | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( SUM ( fact_inventory_360[closing_qty] ), dim_date[date] = d )` |
| 8 | Stock Value | \$#,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( SUM ( fact_inventory_360[closing_value] ), dim_date[date] = d )` |
| 9 | Daily Outflow | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( SUM ( fact_inventory_360[daily_outflow] ), dim_date[date] = d )` |
| 10 | Days of Cover | 0 | `DIVIDE ( [Stock on Hand], [Daily Outflow] )` |
| 11 | Stock Text |  | `IF ( ISBLANK ( [Stock on Hand] ), "", FORMAT ( [Stock on Hand], "#,0" ) & " packs · " & FORMAT ( [Days of Cover], "0" ) & " days of cover" )` |
| 12 | Near-Expiry Value | \$#,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( SUM ( fact_inventory_360[near_expiry_value] ), dim_date[date] = d )` |
| 13 | Medicines Stocked | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( COUNTROWS ( fact_inventory_360 ), dim_date[date] = d, fact_inventory_360[is_stocked] = 1 )` |
| 14 | Medicines to Reorder | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( COUNTROWS ( fact_inventory_360 ), dim_date[date] = d, fact_inventory_360[stock_status] IN { "1 Out of stock", "2 Reorder now" } )` |
| 15 | Out of Stock | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( COUNTROWS ( fact_inventory_360 ), dim_date[date] = d, fact_inventory_360[stock_status] = "1 Out of stock" )` |
| 16 | Packs to Order | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( SUM ( fact_inventory_360[suggested_order_qty] ), dim_date[date] = d, fact_inventory_360[stock_status] IN { "1 Out of stock", "2 Reorder now" } )` |
| 17 | Reorder Fraction |  | `IF ( [Medicines Stocked] > 0, FORMAT ( [Medicines to Reorder] + 0, "#,0" ) & " / " & FORMAT ( [Medicines Stocked], "#,0" ) )` |
| 18 | Reorder Text |  | `FORMAT ( [Out of Stock] + 0, "#,0" ) & " out of stock · " & FORMAT ( [Packs to Order] + 0, "#,0" ) & " packs to order"` |
| 19 | Reorder Colour |  | `IF ( [Medicines to Reorder] + 0 = 0, "#1E8449", "#C0392B" )` |
| 20 | Pharmacy Units Sold | #,0 | `SUM ( fact_inventory_360[units_sold] )` |
| 21 | Hospital Requested | #,0 | `SUM ( fact_inventory_360[hosp_requested_qty] )` |
| 22 | Hospital Unfulfilled | #,0 | `SUM ( fact_inventory_360[hosp_unfulfilled_qty] )` |
| 23 | Demand | #,0 | `[Pharmacy Units Sold] + [Hospital Requested]` |
| 24 | Received Packs | #,0 | `SUM ( fact_inventory_360[received_qty] )` |
| 25 | Shipped Out | #,0 | `SUM ( fact_inventory_360[outflow_qty] )` |
| 26 | Hospital Fill Rate | 0.00% | `IF ( [Hospital Requested] > 0, 1 - DIVIDE ( [Hospital Unfulfilled], [Hospital Requested] ) )` |
| 27 | Fill Rate Text |  | `IF ( [Hospital Requested] > 0, FORMAT ( [Hospital Unfulfilled] + 0, "#,0" ) & " packs hospitals could not get · " & FORMAT ( SUM ( fact_inventory_360[hosp_stockout_days] ) + 0, "#,0" ) & " stock-out days", "" )` |
| 28 | Fill Rate Colour |  | `IF ( ISBLANK ( [Hospital Fill Rate] ) \|\| [Hospital Fill Rate] >= 0.995, "#1E8449", "#C0392B" )` |
| 29 | Inbound Lines | #,0 | `SUM ( fact_inventory_360[inbound_lines] )` |
| 30 | Inbound OTIF % | 0.0% | `DIVIDE ( SUM ( fact_inventory_360[inbound_otif_lines] ), [Inbound Lines] )` |
| 31 | OTIF Fraction |  | `IF ( [Inbound Lines] > 0, FORMAT ( SUM ( fact_inventory_360[inbound_otif_lines] ) + 0, "#,0" ) & " / " & FORMAT ( [Inbound Lines], "#,0" ) )` |
| 32 | Breach Deliveries | #,0 | `SUM ( fact_inventory_360[inbound_breach_lines] ) + 0` |
| 33 | OTIF Text |  | `IF ( [Inbound Lines] > 0, FORMAT ( [Breach Deliveries], "#,0" ) & " deliveries had a temperature breach or knock on the road", "" )` |
| 34 | OTIF Colour |  | `IF ( ISBLANK ( [Inbound OTIF %] ) \|\| [Inbound OTIF %] >= 0.95, "#1E8449", "#C0392B" )` |
| 35 | Room Hours Out of Range | #,0 | `SUMX ( SUMMARIZE ( fact_inventory_360, fact_inventory_360[date_key], fact_inventory_360[warehouse_key], fact_inventory_360[storage_key] ), CALCULATE ( MAX ( fact_inventory_360[storage_oor_hours] ) ) )` |
| 36 | Value Exposed | \$#,0 | `SUM ( fact_inventory_360[exposed_value] )` |
| 37 | Excursion Days | #,0 | `COUNTROWS ( SUMMARIZE ( FILTER ( fact_inventory_360, fact_inventory_360[storage_oor_hours] > 0 ), fact_inventory_360[date_key], fact_inventory_360[warehouse_key], fact_inventory_360[storage_key] ) ) + 0` |
| 38 | Value at Risk per Excursion | \$#,0 | `DIVIDE ( [Value Exposed], [Excursion Days] )` |
| 39 | Reorder Level Days | 0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( DIVIDE ( SUM ( fact_inventory_360[reorder_point] ), SUM ( fact_inventory_360[daily_outflow] ) ), dim_date[date] = d, fact_inventory_360[is_stocked] = 1 )` |
| 40 | Actions | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( COUNTROWS ( fact_inventory_360 ), dim_date[date] = d, fact_inventory_360[action_priority] < 9 )` |
| 41 | High-Priority Actions | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( COUNTROWS ( fact_inventory_360 ), dim_date[date] = d, fact_inventory_360[action_priority] = 1 )` |
| 42 | Quality Checks | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( COUNTROWS ( fact_inventory_360 ), dim_date[date] = d, LEFT ( fact_inventory_360[recommended_action], 7 ) = "Quality" )` |
| 43 | High Priority Text |  | `FORMAT ( [Out of Stock] + 0, "#,0" ) & " out of stock · " & FORMAT ( [Quality Checks] + 0, "#,0" ) & " quality checks"` |
| 44 | High Priority Colour |  | `IF ( [High-Priority Actions] + 0 = 0, "#1E8449", "#C0392B" )` |
| 45 | Action Qty | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( SUM ( fact_inventory_360[action_qty] ), dim_date[date] = d, fact_inventory_360[action_priority] < 9 )` |
| 46 | Packs to Order from Plant | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( SUM ( fact_inventory_360[action_qty] ), dim_date[date] = d, fact_inventory_360[recommended_action] = "Order from plant" )` |
| 47 | Order Lines | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( COUNTROWS ( fact_inventory_360 ), dim_date[date] = d, fact_inventory_360[recommended_action] = "Order from plant" )` |
| 48 | Order Text |  | `FORMAT ( [Order Lines] + 0, "#,0" ) & " medicines to order from the plants"` |
| 49 | Packs to Transfer | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( SUM ( fact_inventory_360[action_qty] ), dim_date[date] = d, LEFT ( fact_inventory_360[recommended_action], 8 ) = "Transfer" )` |
| 50 | Transfer Lines | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( COUNTROWS ( fact_inventory_360 ), dim_date[date] = d, LEFT ( fact_inventory_360[recommended_action], 8 ) = "Transfer" )` |
| 51 | Transfer Text |  | `FORMAT ( [Transfer Lines] + 0, "#,0" ) & " transfers between warehouses instead of new orders"` |
| 52 | Overstock Value | \$#,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( SUM ( fact_inventory_360[closing_value] ), dim_date[date] = d, fact_inventory_360[stock_status] = "4 Overstock" )` |
| 53 | Overstock Items | #,0 | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( COUNTROWS ( fact_inventory_360 ), dim_date[date] = d, fact_inventory_360[stock_status] = "4 Overstock" )` |
| 54 | Overstock Text |  | `FORMAT ( [Overstock Items] + 0, "#,0" ) & " medicines with more than 180 days of cover – pause orders"` |
| 55 | Priority |  | `VAR d = MAX ( dim_date[date] ) RETURN CALCULATE ( SWITCH ( MIN ( fact_inventory_360[action_priority] ), 1, "1 High", 2, "2 Medium", 3, "3 Low" ), dim_date[date] = d, fact_inventory_360[action_priority] < 9 )` |
| 56 | Accept Button Label |  | `IF ( HASONEVALUE ( dim_warehouse[warehouse_id] ) && HASONEVALUE ( dim_medicine[gtin14] ) && HASONEVALUE ( fact_inventory_360[recommended_action] ) && NOT ISBLANK ( [Action Qty] ), "Accept: " & SELECTEDVALUE ( fact_inventory_360[recommended_action] ) & " – " & FORMAT ( [Action Qty], "#,0" ) & " packs of " & SELECTEDVALUE ( dim_medicine[med_name] ) & " for " & SELECTEDVALUE ( dim_warehouse[warehouse_short] ), "Select one row in the action list, then accept the recommendation" )` |
| 57 | Accept URL |  | `VAR base = "http://localhost:8000/actions/ent/act" VAR d = MAX ( dim_date[date] ) RETURN IF ( HASONEVALUE ( dim_warehouse[warehouse_id] ) && HASONEVALUE ( dim_medicine[gtin14] ) && HASONEVALUE ( fact_inventory_360[recommended_action] ) && NOT ISBLANK ( [Action Qty] ), base & "?warehouse_id=" & SELECTEDVALUE ( dim_warehouse[warehouse_id] ) & "&warehouse=" & SUBSTITUTE ( SUBSTITUTE ( SUBSTITUTE ( SELECTEDVALUE ( dim_warehouse[warehouse_short] ), " ", "%20" ), "–", "-" ), "&", "%26" ) & "&gtin14=" & SELECTEDVALUE ( dim_medicine[gtin14] ) & "&medicine=" & SUBSTITUTE ( SUBSTITUTE ( SUBSTITUTE ( SELECTEDVALUE ( dim_medicine[med_name] ), " ", "%20" ), "–", "-" ), "&", "%26" ) & "&status=" & SUBSTITUTE ( SUBSTITUTE ( SUBSTITUTE ( SELECTEDVALUE ( fact_inventory_360[Stock status] ), " ", "%20" ), "–", "-" ), "&", "%26" ) & "&action=" & SUBSTITUTE ( SUBSTITUTE ( SUBSTITUTE ( SELECTEDVALUE ( fact_inventory_360[recommended_action] ), " ", "%20" ), "–", "-" ), "&", "%26" ) & "&qty=" & FORMAT ( [Action Qty], "0" ) & "&from_warehouse=" & CALCULATE ( SELECTEDVALUE ( fact_inventory_360[donor_warehouse] ), dim_date[date] = d ) & "&as_of=" & FORMAT ( [Last Day], "yyyy-mm-dd" ), base )` |
