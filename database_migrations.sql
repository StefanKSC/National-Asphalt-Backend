-- ========================================
-- DATABASE MIGRATION SCRIPT
-- National Asphalt Application
-- ========================================
-- Purpose: Track all database schema changes made during development
-- Instructions: Run this script on production database to sync with dev
-- 
-- Created: January 11, 2026
-- Last Updated: January 11, 2026
-- ========================================

-- IMPORTANT: Review each change before executing on production!
-- Backup your production database before running this script!

-- ========================================
-- CHANGE LOG
-- ========================================
-- Format for each change:
-- Date: YYYY-MM-DD
-- Description: Brief description of change
-- Author/Ticket: Reference if applicable
-- ========================================

-- Example template for adding changes:
-- -- Date: 2026-01-11
-- -- Description: Added new column to track customer status
-- -- ALTER TABLE tblCustomers ADD COLUMN cust_Status VARCHAR(20) DEFAULT 'Active';

-- ========================================
-- MIGRATION HISTORY (Add new changes below)
-- ========================================

-- Date: 2026-01-11
-- Description: Migration tracking initialized
-- No changes yet - this file will track all future database modifications

-- Date: 2026-01-11
-- Description: Add archiving system for sites - adds Site_Archived column
-- Allows sites to be archived instead of deleted. Archived sites and their data will be hidden.
ALTER TABLE tblSites ADD COLUMN Site_Archived TINYINT(1) DEFAULT 0 COMMENT '0=Active, 1=Archived';

-- Date: 2026-03-25
-- Description: Add stock categories and link products to categories
CREATE TABLE IF NOT EXISTS tblStockCategory (
	Category_ID INT AUTO_INCREMENT PRIMARY KEY,
	Category_Name VARCHAR(100) NOT NULL,
	Category_IsDeleted TINYINT(1) NOT NULL DEFAULT 0,
	Category_LastModified DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
	UNIQUE KEY uq_stock_category_name (Category_Name)
);

ALTER TABLE tblProduct ADD COLUMN IF NOT EXISTS pr_CategoryId INT NULL;

-- ========================================
-- END OF MIGRATIONS
-- ========================================
