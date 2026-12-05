CREATE DATABASE IF NOT EXISTS revenue_radar_engine
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE revenue_radar_engine;

DROP VIEW IF EXISTS vw_churn_early_warning;
DROP VIEW IF EXISTS vw_renewal_risk_radar;
DROP VIEW IF EXISTS vw_pipeline_stage_summary;

DROP TABLE IF EXISTS fact_churn_signals;
DROP TABLE IF EXISTS fact_renewal_radar;
DROP TABLE IF EXISTS fact_revenue_pipeline;
DROP TABLE IF EXISTS quarantine_rows;
DROP TABLE IF EXISTS pipeline_run_log;
DROP TABLE IF EXISTS dim_account_tier;
DROP TABLE IF EXISTS dim_customer;
DROP TABLE IF EXISTS dim_date;

-- ============================================================================
-- 1. Dimensions
-- ============================================================================

CREATE TABLE dim_date (
    date_key INT PRIMARY KEY,                 -- YYYYMMDD
    full_date DATE NOT NULL UNIQUE,
    year_num INT NOT NULL,
    quarter_num INT NOT NULL,
    month_num INT NOT NULL,
    month_name VARCHAR(15) NOT NULL,
    `year_month` CHAR(7) NOT NULL,            -- YYYY-MM
    week_of_year INT NOT NULL,
    day_of_week INT NOT NULL,
    day_name VARCHAR(15) NOT NULL,
    is_weekend TINYINT(1) NOT NULL DEFAULT 0,
    INDEX idx_dim_date_ym (`year_month`)
) ENGINE=InnoDB;

CREATE TABLE dim_account_tier (
    tier_id INT AUTO_INCREMENT PRIMARY KEY,
    tier_name VARCHAR(32) NOT NULL UNIQUE,
    min_revenue DECIMAL(14, 2) NOT NULL,
    base_conversion_prob DECIMAL(6, 4) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE dim_customer (
    customer_id VARCHAR(32) PRIMARY KEY,
    country VARCHAR(100) NOT NULL,
    account_tier VARCHAR(32) NOT NULL,
    first_order_date DATE NOT NULL,
    first_order_date_key INT NOT NULL,
    last_order_date DATE NOT NULL,
    last_order_date_key INT NOT NULL,
    total_orders INT NOT NULL DEFAULT 0,
    total_units INT NOT NULL DEFAULT 0,
    total_revenue DECIMAL(14, 2) NOT NULL DEFAULT 0.00,
    avg_order_value DECIMAL(12, 2) NOT NULL DEFAULT 0.00,
    expected_cadence_days INT NOT NULL DEFAULT 90,
    INDEX idx_dim_cust_tier (account_tier),
    CONSTRAINT fk_cust_first_date FOREIGN KEY (first_order_date_key) REFERENCES dim_date (date_key),
    CONSTRAINT fk_cust_last_date FOREIGN KEY (last_order_date_key) REFERENCES dim_date (date_key)
) ENGINE=InnoDB;

-- ============================================================================
-- 2. Fact Tables
-- ============================================================================

CREATE TABLE fact_revenue_pipeline (
    opportunity_id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(32) NOT NULL,
    country VARCHAR(100) NOT NULL,
    account_tier VARCHAR(32) NOT NULL,
    pipeline_stage VARCHAR(32) NOT NULL,      -- COMMIT, BEST_CASE, EARLY_PIPELINE, AT_RISK_RECOVERY
    projected_close_date DATE NOT NULL,
    projected_close_date_key INT NOT NULL,
    estimated_deal_value DECIMAL(14, 2) NOT NULL DEFAULT 0.00,
    win_probability DECIMAL(6, 4) NOT NULL DEFAULT 0.5000,
    weighted_pipeline_value DECIMAL(14, 2) NOT NULL DEFAULT 0.00,
    days_since_last_order INT NOT NULL DEFAULT 0,
    INDEX idx_frp_stage (pipeline_stage),
    INDEX idx_frp_customer (customer_id),
    CONSTRAINT fk_frp_close_date FOREIGN KEY (projected_close_date_key) REFERENCES dim_date (date_key)
) ENGINE=InnoDB;

CREATE TABLE fact_renewal_radar (
    renewal_id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(32) NOT NULL,
    country VARCHAR(100) NOT NULL,
    account_tier VARCHAR(32) NOT NULL,
    last_order_date DATE NOT NULL,
    expected_renewal_date DATE NOT NULL,
    renewal_date_key INT NOT NULL,
    days_to_renewal INT NOT NULL,
    expected_renewal_value DECIMAL(14, 2) NOT NULL DEFAULT 0.00,
    renewal_health_status VARCHAR(24) NOT NULL, -- ON_TRACK, UPCOMING_WINDOW, OVERDUE_RENEWAL, CHURN_THREAT
    early_warning_flag TINYINT(1) NOT NULL DEFAULT 0,
    INDEX idx_frr_status (renewal_health_status),
    INDEX idx_frr_warning (early_warning_flag),
    CONSTRAINT fk_frr_renewal_date FOREIGN KEY (renewal_date_key) REFERENCES dim_date (date_key)
) ENGINE=InnoDB;

CREATE TABLE fact_churn_signals (
    customer_id VARCHAR(32) PRIMARY KEY,
    country VARCHAR(100) NOT NULL,
    account_tier VARCHAR(32) NOT NULL,
    days_since_last_order INT NOT NULL,
    expected_cadence_days INT NOT NULL,
    cadence_ratio DECIMAL(8, 2) NOT NULL DEFAULT 0.00,
    recent_vs_prior_spend_delta DECIMAL(14, 2) NOT NULL DEFAULT 0.00,
    churn_risk_score INT NOT NULL DEFAULT 0,
    churn_risk_tier VARCHAR(20) NOT NULL,     -- LOW, MEDIUM, HIGH, CRITICAL
    early_warning_reason VARCHAR(255) NOT NULL,
    INDEX idx_fcs_tier (churn_risk_tier),
    INDEX idx_fcs_score (churn_risk_score)
) ENGINE=InnoDB;

-- ============================================================================
-- 3. Quarantine & Run Audit Tables
-- ============================================================================

CREATE TABLE quarantine_rows (
    quarantine_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    source_file VARCHAR(255) NOT NULL,
    source_row_num INT NULL,
    raw_invoice VARCHAR(64) NULL,
    raw_stock_code VARCHAR(64) NULL,
    raw_description VARCHAR(255) NULL,
    raw_quantity VARCHAR(64) NULL,
    raw_invoice_date VARCHAR(64) NULL,
    raw_price VARCHAR(64) NULL,
    raw_customer_id VARCHAR(64) NULL,
    raw_country VARCHAR(100) NULL,
    quarantine_stage VARCHAR(40) NOT NULL,
    quarantine_reason VARCHAR(255) NOT NULL,
    quarantined_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE pipeline_run_log (
    run_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    run_started_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    run_completed_at TIMESTAMP NULL,
    snapshot_date DATE NOT NULL,
    raw_rows_read INT NOT NULL DEFAULT 0,
    clean_rows_used INT NOT NULL DEFAULT 0,
    quarantined_rows_count INT NOT NULL DEFAULT 0,
    accounts_scored INT NOT NULL DEFAULT 0,
    status_message VARCHAR(255) NULL
) ENGINE=InnoDB;

-- ============================================================================
-- 4. Analytical Views (for PDF Report & Power BI PBIP)
-- ============================================================================

CREATE VIEW vw_pipeline_stage_summary AS
SELECT
    pipeline_stage,
    account_tier,
    COUNT(*) AS opportunity_count,
    ROUND(SUM(estimated_deal_value), 2) AS total_pipeline_value,
    ROUND(SUM(weighted_pipeline_value), 2) AS total_weighted_pipeline,
    ROUND(AVG(win_probability) * 100, 1) AS avg_win_prob_pct
FROM fact_revenue_pipeline
GROUP BY pipeline_stage, account_tier;

CREATE VIEW vw_renewal_risk_radar AS
SELECT
    renewal_health_status,
    account_tier,
    COUNT(*) AS renewal_count,
    SUM(early_warning_flag) AS early_warning_accounts,
    ROUND(SUM(expected_renewal_value), 2) AS total_renewal_value,
    ROUND(SUM(CASE WHEN early_warning_flag = 1 THEN expected_renewal_value ELSE 0 END), 2) AS at_risk_renewal_value
FROM fact_renewal_radar
GROUP BY renewal_health_status, account_tier;

CREATE VIEW vw_churn_early_warning AS
SELECT
    s.customer_id,
    s.country,
    s.account_tier,
    s.days_since_last_order,
    s.expected_cadence_days,
    s.cadence_ratio,
    s.recent_vs_prior_spend_delta,
    s.churn_risk_score,
    s.churn_risk_tier,
    s.early_warning_reason,
    r.expected_renewal_date,
    r.expected_renewal_value
FROM fact_churn_signals s
LEFT JOIN fact_renewal_radar r
    ON s.customer_id = r.customer_id
WHERE s.churn_risk_tier IN ('HIGH', 'CRITICAL');