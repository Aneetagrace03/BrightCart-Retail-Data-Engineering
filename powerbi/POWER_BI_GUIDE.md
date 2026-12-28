# Power BI Dashboard Setup

## PostgreSQL connection
1. Install Power BI Desktop on Windows and the PostgreSQL Npgsql provider if Power BI requests it.
2. Open Power BI Desktop → Get Data → PostgreSQL database.
3. Server: `localhost:5432`; Database: `retail_db`.
4. Select **Import** and authenticate with the local PostgreSQL user.
5. Select `gold.fact_sales`, `gold.dim_date`, `gold.dim_customer`, `gold.dim_product`, and `gold.dim_store`. You can alternatively select the four `gold.vw_*` reporting views.
6. In Model view, confirm relationships from fact_sales to each dimension using the surrogate keys. The SQL fact table already contains those keys.

## Dashboard pages and measures
Create these DAX measures:

```DAX
Total Revenue = SUM(fact_sales[net_revenue])
Total Orders = DISTINCTCOUNT(fact_sales[order_id])
Units Sold = SUM(fact_sales[quantity])
Gross Profit = SUM(fact_sales[gross_profit])
Average Order Value = DIVIDE([Total Revenue], [Total Orders])
Profit Margin % = DIVIDE([Gross Profit], [Total Revenue])
```

Build pages:
- **Sales Overview:** KPI cards for Total Revenue, Total Orders, Units Sold, Average Order Value; monthly revenue line chart.
- **Revenue Analysis:** revenue by year/month and channel; add date slicers.
- **Product Analysis:** revenue and units by category/product; top 10 products bar chart.
- **Customer Analysis:** lifetime value by customer and segment; top customer table.
- **Regional Performance:** revenue by region, city and store; use a bar chart or map where geographic fields are recognised.

Save the report as `powerbi/Retail_Sales_Dashboard.pbix`. The PBIX must be created and saved in Power BI Desktop on your Windows computer; it cannot be generated reliably by this Python project.
