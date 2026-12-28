-- =====================================================================
-- TRUY VẤN KIỂM TRA DỮ LIỆU LAKEHOUSE
-- Đưa lên Superset: python3 superset/import_saved_queries.py
--
-- A. Tổng quan               B. Dữ liệu gốc (Bronze)
-- C. Làm sạch (Silver)       D. Dữ liệu cách ly
-- E. Đối soát và bất thường  F. Nhà ở và chung cư
-- G. Thị trường              K. Kiểm chứng dữ liệu
-- L. Pháp lý
-- M. Kiểm tra từng hình trong chương 4 (M8 = Hình 4.8)
-- =====================================================================

-- ############ A. TỔNG QUAN ############

-- A3. Danh sách cột của bảng fct_listing
SHOW COLUMNS IN gold.fct_listing;

-- ############ C. LÀM SẠCH (SILVER) ############

-- C2. Kiểm tra chất lượng dữ liệu Silver
SELECT
    COUNT(*) AS tong,
    SUM(
        CASE
            WHEN price_vnd IS NULL
            OR price_vnd < 0 THEN 1
            ELSE 0
        END
    ) AS loi_gia,
    SUM(
        CASE
            WHEN area_m2 IS NULL
            OR area_m2 <= 0 THEN 1
            ELSE 0
        END
    ) AS loi_dien_tich,
    SUM(
        CASE
            WHEN district IS NULL THEN 1
            ELSE 0
        END
    ) AS thieu_quan,
    COUNT(*) - COUNT(DISTINCT listing_key) AS trung_tin
FROM silver.listing_current;

-- C3. Thống kê loại thay đổi của tin đăng
SELECT change_type, COUNT(*) AS so_dong
FROM silver.listing_history
GROUP BY
    change_type
ORDER BY so_dong DESC;

-- C4. Lịch sử giá của một tin đăng
SELECT
    crawl_date,
    change_type,
    ROUND(price_vnd / 1e9, 2) AS gia_ty,
    ROUND(price_change_pct, 1) AS thay_doi_pct
FROM silver.listing_history
WHERE
    source_listing_id = '127233661'
    AND change_type IN ('NEW', 'PRICE_CHANGED')
ORDER BY crawl_timestamp;

-- C5. Ngưỡng phân vị 1% và 99% theo loại hình
-- Đơn vị giá: triệu đồng/m2. Đơn vị diện tích: m2.
SELECT
    property_type,
    COUNT(*) AS so_tin,
    ROUND(
        percentile_approx (price_per_m2, 0.01) / 1e6,
        1
    ) AS gia_m2_duoi,
    ROUND(
        percentile_approx (price_per_m2, 0.99) / 1e6,
        1
    ) AS gia_m2_tren,
    percentile_approx (area_m2, 0.01) AS dt_duoi,
    percentile_approx (area_m2, 0.99) AS dt_tren
FROM silver.listing_current
WHERE
    transaction_type = 'sale'
    AND price_per_m2 > 0
GROUP BY
    property_type
ORDER BY so_tin DESC;

-- ############ D. DỮ LIỆU CÁCH LY ############

-- D1. Thống kê dữ liệu cách ly theo loại lỗi
SELECT
    primary_quality_flag AS loai_loi,
    COUNT(*) AS so_dong,
    COUNT(DISTINCT source_listing_id) AS so_tin
FROM silver.listing_quarantine
GROUP BY
    primary_quality_flag
ORDER BY so_dong DESC;

-- D2. Chi tiết các dòng thiếu diện tích
SELECT
    source_listing_id,
    title,
    price_vnd,
    area_m2,
    district,
    quality_errors
FROM silver.listing_quarantine
WHERE
    primary_quality_flag = 'MISSING_AREA'
LIMIT 10;

-- D3. Dữ liệu gốc của một tin thiếu diện tích
SELECT
    snapshot_id,
    payload.ad.subject AS tieu_de,
    payload.ad.price AS gia,
    payload.ad.size AS dien_tich
FROM bronze.raw_properties
WHERE
    source_listing_id = '135827937'
ORDER BY crawl_timestamp DESC
LIMIT 3;

-- ############ E. ĐỐI SOÁT VÀ BẤT THƯỜNG ############

-- E3. Chung cư bị gắn cờ bất thường, giá cao nhất
SELECT l.source_listing_id, l.title, l.area_m2, ROUND(f.current_price_vnd / 1e9, 1) AS gia_ty, f.outlier_reason
FROM gold.fct_listing f
    JOIN silver.listing_current l ON f.listing_key = l.listing_key
    JOIN gold.dim_property_type pt ON f.property_type_key = pt.property_type_key
WHERE
    f.transaction_type = 'sale'
    AND pt.property_category = 'APARTMENT'
    AND f.is_price_outlier
ORDER BY f.current_price_vnd DESC
LIMIT 10;

-- E4. Tin bán có giá/m2 cao nhất
SELECT
    source_listing_id,
    title,
    area_m2,
    ROUND(price_vnd / 1e9, 2) AS gia_ty,
    ROUND(price_per_m2 / 1e6, 1) AS trieu_m2
FROM silver.listing_current
WHERE
    transaction_type = 'sale'
    AND property_type IN ('Nhà ở', 'Căn hộ/Chung cư')
ORDER BY price_per_m2 DESC
LIMIT 10;

-- E6. Tin có giá trong tiêu đề khác giá khai báo
-- Lấy tin có giá khai báo gấp khoảng 10 hoặc 100 lần giá trong tiêu đề.
-- Bỏ tin mà số tỷ trong tiêu đề là dòng tiền hoặc mức giảm giá.
WITH
    tach_gia AS (
        SELECT
            listing_key,
            source_listing_id,
            title,
            price_vnd / 1e9 AS gia_o_gia,
            CAST(
                REPLACE(
                    regexp_extract (
                        LOWER(title),
                        '([0-9]+([.,][0-9]+)?) ?(tỷ|tỉ)',
                        1
                    ),
                    ',',
                    '.'
                ) AS DOUBLE
            ) AS gia_tieu_de
        FROM silver.listing_current
        WHERE
            transaction_type = 'sale'
            AND property_type IN ('Nhà ở', 'Căn hộ/Chung cư')
    )
SELECT t.source_listing_id, t.title, t.gia_tieu_de, ROUND(t.gia_o_gia, 2) AS gia_o_gia, f.is_price_outlier AS bi_gan_co
FROM tach_gia t
    JOIN gold.fct_listing f ON f.listing_key = t.listing_key
WHERE
    t.gia_tieu_de > 0
    AND (
        t.gia_o_gia / t.gia_tieu_de BETWEEN 9.8 AND 10.2
        OR t.gia_o_gia / t.gia_tieu_de BETWEEN 98 AND 102
    )
    AND NOT LOWER(t.title) RLIKE 'giảm|dòng tiền|doanh thu|thu nhập|năm|thuê|lỗ|bớt|thêm'
ORDER BY t.gia_o_gia DESC
LIMIT 50;

-- E9. Số tin bất thường theo loại hình và lý do
SELECT pt.property_type, COALESCE(
        f.outlier_reason, 'BÌNH THƯỜNG'
    ) AS ly_do, COUNT(*) AS so_tin
FROM gold.fct_listing f
    JOIN gold.dim_property_type pt ON f.property_type_key = pt.property_type_key
WHERE
    f.transaction_type = 'sale'
    AND pt.property_category IN ('HOUSE', 'APARTMENT')
GROUP BY
    pt.property_type,
    COALESCE(
        f.outlier_reason,
        'BÌNH THƯỜNG'
    )
ORDER BY pt.property_type, so_tin DESC;

-- ############ F. NHÀ Ở VÀ CHUNG CƯ ############

-- F1. Giá trung vị nhà ở và chung cư
SELECT
    property_type,
    COUNT(*) AS so_tin,
    ROUND(
        percentile_approx (price_vnd, 0.5) / 1e9,
        2
    ) AS trung_vi_ty,
    ROUND(
        percentile_approx (price_per_m2, 0.5) / 1e6,
        1
    ) AS trung_vi_trieu_m2
FROM gold.ml_price_features
WHERE
    property_category IN ('HOUSE', 'APARTMENT')
GROUP BY
    property_type;

-- F2. Tỷ lệ chung cư có giá cao hơn trung vị nhà ở
WITH
    nha AS (
        SELECT
            percentile_approx (price_vnd, 0.5) AS trung_vi_nha
        FROM gold.ml_price_features
        WHERE
            property_category = 'HOUSE'
    )
SELECT
    COUNT(*) AS tong_chung_cu,
    SUM(
        CASE
            WHEN price_vnd > trung_vi_nha THEN 1
            ELSE 0
        END
    ) AS cao_hon_nha,
    ROUND(
        100.0 * SUM(
            CASE
                WHEN price_vnd > trung_vi_nha THEN 1
                ELSE 0
            END
        ) / COUNT(*),
        1
    ) AS phan_tram
FROM gold.ml_price_features
    CROSS JOIN nha
WHERE
    property_category = 'APARTMENT';

-- F3. Chung cư có giá cao nhất
SELECT l.source_listing_id, l.title, f.district, f.area_m2, ROUND(f.price_vnd / 1e9, 1) AS gia_ty
FROM gold.ml_price_features f
    JOIN silver.listing_current l ON f.listing_key = l.listing_key
WHERE
    f.property_category = 'APARTMENT'
ORDER BY f.price_vnd DESC
LIMIT 10;

-- F6. Căn hộ có giá cao hơn nhà ở trong cùng khu vực
-- Mỗi dòng là một cặp: a là căn hộ, b là nhà ở, đều là tin bán.
-- Cùng khu vực = cùng phường, cùng đường ở TP. Thủ Đức. Thêm cùng số phòng ngủ để so công bằng.
-- Đổi quận ở dòng WHERE. Một căn hộ có thể lặp lại vì ghép được với nhiều nhà.
SELECT
    a.title AS can_ho,
    a.area_m2 AS m2_can_ho,
    a.price_vnd / 1e9 AS gia_can_ho_ty,
    b.title AS nha_o,
    b.area_m2 AS m2_nha,
    b.price_vnd / 1e9 AS gia_nha_ty,
    a.ward AS phuong,
    a.street AS duong
FROM silver.listing_current a
    JOIN silver.listing_current b ON a.district = b.district
    AND a.ward = b.ward
    AND a.street = b.street
    AND a.bedrooms = b.bedrooms
WHERE
    a.district = 'Thành phố Thủ Đức'
    AND a.property_type = 'Căn hộ/Chung cư'
    AND b.property_type = 'Nhà ở'
    AND a.transaction_type = 'sale'
    AND b.transaction_type = 'sale'
    AND a.price_vnd > b.price_vnd
ORDER BY a.street, a.price_vnd DESC, b.price_vnd
LIMIT 10;

-- ############ G. THỊ TRƯỜNG ############

-- G1. Số tin bán, thuê và số tin đang rao
SELECT
    transaction_type,
    COUNT(*) AS so_tin,
    SUM(
        CASE
            WHEN is_active THEN 1
            ELSE 0
        END
    ) AS dang_rao
FROM gold.fct_listing
GROUP BY
    transaction_type;

-- G2. Giá/m2 nhà ở theo quận
-- Chỉ lấy quận có ít nhất 30 tin.
SELECT district, COUNT(*) AS so_tin, ROUND(
        percentile_approx (price_per_m2, 0.5) / 1e6, 1
    ) AS trieu_m2
FROM gold.ml_price_features
WHERE
    property_category = 'HOUSE'
GROUP BY
    district
HAVING
    COUNT(*) >= 30
ORDER BY trieu_m2 DESC;

-- G3. Giá thuê chung cư theo quận
-- Chỉ lấy quận có ít nhất 30 tin.
SELECT loc.district, COUNT(*) AS so_tin, ROUND(
        percentile_approx (f.current_price_vnd, 0.5) / 1e6, 1
    ) AS trieu_thang
FROM gold.fct_listing f
    JOIN gold.dim_location loc ON f.location_key = loc.location_key
    JOIN gold.dim_property_type pt ON f.property_type_key = pt.property_type_key
WHERE
    f.transaction_type = 'rent'
    AND f.is_market_eligible
    AND NOT f.is_price_outlier
    AND pt.property_category = 'APARTMENT'
GROUP BY
    loc.district
HAVING
    COUNT(*) >= 30
ORDER BY trieu_thang DESC;

-- ############ K. KIỂM CHỨNG BIỂU ĐỒ ############

-- K4. Truy vết một tin qua Bronze, Silver, Gold
-- Đổi mã tin ở dòng WHERE cuối. Hai cột cuối trống khi tin không thuộc bảng ml_price_features.
SELECT
    l.source_listing_id,
    l.title,
    b.payload.ad.price AS bronze_gia,
    l.price_vnd AS silver_gia,
    f.current_price_vnd AS gold_gia,
    b.payload.ad.size AS bronze_dt,
    l.area_m2 AS silver_dt,
    f.area_m2 AS gold_dt,
    ROUND(
        b.payload.ad.price / b.payload.ad.size
    ) AS tinh_tu_bronze,
    ROUND(m.price_per_m2) AS gia_m2_bieu_do,
    m.district AS quan_bieu_do
FROM silver.listing_current l
    JOIN bronze.raw_properties b ON b.source_listing_id = l.source_listing_id
    AND b.snapshot_id = l.snapshot_id
    JOIN gold.fct_listing f ON f.listing_key = l.listing_key
    LEFT JOIN gold.ml_price_features m ON m.listing_key = l.listing_key
WHERE
    l.source_listing_id = '127233661';

-- K9. Nhóm pháp lý "Không rõ": xem từng tin
SELECT
    l.source_listing_id,
    l.title,
    m.district,
    b.payload.ad_params.property_legal_document.value AS phap_ly_goc,
    ROUND(m.price_per_m2 / 1e6, 1) AS trieu_m2,
    LOWER(
        CONCAT_WS(' ', l.title, l.description)
    ) RLIKE 'sổ hồng|sổ đỏ|sổ riêng|shr|có sổ' AS mo_ta_nhac_den_so
FROM gold.ml_price_features m
    JOIN silver.listing_current l ON l.listing_key = m.listing_key
    JOIN bronze.raw_properties b ON b.source_listing_id = l.source_listing_id
    AND b.snapshot_id = l.snapshot_id
WHERE
    m.legal_category = 'Không rõ'
    AND m.property_type = 'Nhà ở'
LIMIT 20;

-- K10. Nhóm pháp lý "Không rõ": tỷ lệ tin có nhắc đến sổ trong tiêu đề hoặc mô tả
SELECT
    m.property_type,
    COUNT(*) AS so_tin,
    SUM(
        CASE
            WHEN LOWER(
                CONCAT_WS(' ', l.title, l.description)
            ) RLIKE 'sổ hồng|sổ đỏ|sổ riêng|shr|có sổ' THEN 1
            ELSE 0
        END
    ) AS co_nhac_den_so,
    ROUND(
        100.0 * AVG(
            CASE
                WHEN LOWER(
                    CONCAT_WS(' ', l.title, l.description)
                ) RLIKE 'sổ hồng|sổ đỏ|sổ riêng|shr|có sổ' THEN 1
                ELSE 0
            END
        ),
        1
    ) AS phan_tram
FROM gold.ml_price_features m
    JOIN silver.listing_current l ON l.listing_key = m.listing_key
WHERE
    m.legal_category = 'Không rõ'
GROUP BY
    m.property_type;

-- K11. Các giá trị pháp lý chi tiết trong từng nhóm (nhà ở)
-- Đơn vị: triệu đồng/m2.
SELECT
    m.legal_category AS nhom,
    COALESCE(l.legal_status, 'Không khai') AS phap_ly_chi_tiet,
    COUNT(*) AS so_tin,
    ROUND(
        percentile_approx (m.price_per_m2, 0.5) / 1e6,
        1
    ) AS trung_vi_trieu_m2
FROM gold.ml_price_features m
    JOIN silver.listing_current l ON l.listing_key = m.listing_key
WHERE
    m.property_type = 'Nhà ở'
GROUP BY
    m.legal_category,
    COALESCE(l.legal_status, 'Không khai')
ORDER BY so_tin DESC;

-- K12. So sánh "Có sổ" và "Không rõ" trong từng quận (nhà ở)
-- Đơn vị: triệu đồng/m2. Chỉ lấy quận có ít nhất 30 tin mỗi nhóm.
SELECT
    district,
    COUNT(
        CASE
            WHEN legal_category = 'Có sổ' THEN 1
        END
    ) AS so_tin_co_so,
    COUNT(
        CASE
            WHEN legal_category = 'Không rõ' THEN 1
        END
    ) AS so_tin_khong_ro,
    ROUND(
        percentile_approx (
            CASE
                WHEN legal_category = 'Có sổ' THEN price_per_m2
            END,
            0.5
        ) / 1e6,
        1
    ) AS co_so,
    ROUND(
        percentile_approx (
            CASE
                WHEN legal_category = 'Không rõ' THEN price_per_m2
            END,
            0.5
        ) / 1e6,
        1
    ) AS khong_ro
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
GROUP BY
    district
HAVING
    COUNT(
        CASE
            WHEN legal_category = 'Có sổ' THEN 1
        END
    ) >= 30
    AND COUNT(
        CASE
            WHEN legal_category = 'Không rõ' THEN 1
        END
    ) >= 30
ORDER BY co_so DESC;

-- K14. Giá nhà ở và chung cư tại phường Long Thạnh Mỹ, TP. Thủ Đức
-- Đơn vị: tỷ đồng, triệu đồng/m2.
SELECT
    property_type,
    COUNT(*) AS so_tin,
    ROUND(
        percentile (price_vnd, 0.5) / 1e9,
        2
    ) AS gia_ty,
    ROUND(
        percentile (price_per_m2, 0.5) / 1e6,
        1
    ) AS trieu_m2,
    percentile (area_m2, 0.5) AS dien_tich
FROM gold.ml_price_features
WHERE
    ward = 'Phường Long Thạnh Mỹ (Quận 9 cũ)'
    AND property_type IN ('Nhà ở', 'Căn hộ/Chung cư')
GROUP BY
    property_type;

-- ############ L. PHÁP LÝ ############
-- Xem thêm K9 đến K12.

-- L1. Pháp lý người đăng khai (nhà bán)
-- Mỗi tin một dòng. NULL là người đăng bỏ trống, trên biểu đồ là nhóm "Không rõ".
SELECT legal_status, COUNT(*) AS so_tin
FROM silver.listing_current
WHERE transaction_type = 'sale'
  AND property_type = 'Nhà ở'
GROUP BY legal_status
ORDER BY so_tin DESC;

-- ############ M. KIỂM TRA TỪNG HÌNH TRONG CHƯƠNG 4 ############
-- Mỗi câu kiểm một con số trên hình. M8 là Hình 4.8.
-- Hình đếm tin: đếm lại, ra đúng số trên hình là được.
-- Hình trung vị: đếm số tin rẻ hơn và đắt hơn con số trên hình.
--   Trung vị là giá đứng giữa, nên hai bên phải gần bằng nhau.
--   Tin có giá đúng bằng con số đó không tính vào bên nào.

-- M1. Hình 4.1: số tin nhà ở
-- Trên hình: nhà ở 72.981 tin (39,8%).
SELECT COUNT(*) AS so_tin
FROM silver.listing_current
WHERE
    is_market_eligible
    AND property_type = 'Nhà ở';

-- M2. Hình 4.2: số tin căn hộ cho thuê
-- Trên hình: 36.605 tin.
SELECT COUNT(*) AS so_tin
FROM silver.listing_current
WHERE
    is_market_eligible
    AND property_type = 'Căn hộ/Chung cư'
    AND transaction_type = 'rent';

-- M3. Hình 4.3: số tin cho thuê ở Gò Vấp
-- Trên hình: 14.412 tin.
SELECT COUNT(*) AS so_tin
FROM silver.listing_current
WHERE
    is_market_eligible
    AND district = 'Quận Gò Vấp'
    AND transaction_type = 'rent';

-- M4. Hình 4.4: một nửa số tin có giá dưới 5,4 tỷ
-- Trên hình: trung vị 5,4 tỷ (Bảng 4.2). Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_vnd < 5.4e9) AS re_hon,
    COUNT_IF (price_vnd > 5.4e9) AS dat_hon
FROM gold.ml_price_features
WHERE
    price_vnd > 0;

-- M5. Hình 4.5: một nửa số tin có giá/m2 dưới 93 triệu
-- Trên hình: trung vị 93 triệu/m2 (Bảng 4.2). Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 93e6) AS re_hon,
    COUNT_IF (price_per_m2 > 93e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    price_per_m2 > 0;

-- M6. Hình 4.6: một nửa số tin rộng từ 45 đến 86 m2
-- Theo Bảng 4.2 phải ra khoảng 50%.
SELECT ROUND(
        100 * COUNT_IF (area_m2 BETWEEN 45 AND 86) / COUNT(*), 1
    ) AS phan_tram
FROM gold.ml_price_features;

-- M7. Hình 4.7: giá/m2 nhà ở
-- Trên hình: 109,8 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 109.8e6) AS re_hon,
    COUNT_IF (price_per_m2 > 109.8e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở';

-- M8. Hình 4.8: giá/m2 nhà ở Quận 1
-- Trên hình: 225 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 225e6) AS re_hon,
    COUNT_IF (price_per_m2 > 225e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND district = 'Quận 1';

-- M9. Hình 4.9: giá/m2 nhà cách chợ Bến Thành dưới 2 km
-- Trên hình: 199,2 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 199.2e6) AS re_hon,
    COUNT_IF (price_per_m2 > 199.2e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND SQRT(
        POW ((latitude - 10.7725) * 111, 2) + POW (
            (longitude - 106.6980) * 109,
            2
        )
    ) < 2;

-- M10. Hình 4.10: giá thuê nhà Quận 1
-- Trên hình: 25 triệu/tháng. Đúng khi hai cột sau gần bằng nhau. Đã bỏ tin giá bất thường như biểu đồ.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (f.current_price_vnd < 25e6) AS re_hon,
    COUNT_IF (f.current_price_vnd > 25e6) AS dat_hon
FROM gold.fct_listing f
    JOIN silver.listing_current l ON l.listing_key = f.listing_key
WHERE
    f.is_market_eligible
    AND NOT f.is_price_outlier
    AND l.transaction_type = 'rent'
    AND l.property_type = 'Nhà ở'
    AND l.district = 'Quận 1';

-- M11. Hình 4.11: phường đắt nhất, Phường 2 Quận 3
-- Trên hình: 256,4 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 256.4e6) AS re_hon,
    COUNT_IF (price_per_m2 > 256.4e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND district = 'Quận 3'
    AND ward = 'Phường 2';

-- M12. Hình 4.12: nơi rẻ nhất, xã Tân Thông Hội
-- Trên hình: 16,1 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 16.1e6) AS re_hon,
    COUNT_IF (price_per_m2 > 16.1e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND ward = 'Xã Tân Thông Hội';

-- M13. Hình 4.13: giá/m2 nhà không rõ pháp lý
-- Trên hình: 115,2 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 115.2e6) AS re_hon,
    COUNT_IF (price_per_m2 > 115.2e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND legal_category = 'Không rõ';

-- M14. Hình 4.14: giá nhà dưới 30 m2
-- Trên hình: 2,94 tỷ. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_vnd < 2.94e9) AS re_hon,
    COUNT_IF (price_vnd > 2.94e9) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND area_m2 < 30;

-- M15. Hình 4.15: giá/m2 nhà dưới 30 m2
-- Trên hình: 137,4 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 137.4e6) AS re_hon,
    COUNT_IF (price_per_m2 > 137.4e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND area_m2 < 30;

-- M16. Hình 4.16: số tin nhà ở từ 4 đến dưới 7 tỷ
-- Trên hình: 15.602 tin.
SELECT COUNT(*) AS so_tin
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND price_vnd >= 4e9
    AND price_vnd < 7e9;

-- M17. Hình 4.17: tỷ lệ căn hộ từ 2 đến dưới 4 tỷ
-- Trên hình: 51,8%.
SELECT ROUND(
        100 * COUNT_IF (
            price_vnd >= 2e9
            AND price_vnd < 4e9
        ) / COUNT(*), 1
    ) AS phan_tram
FROM gold.ml_price_features
WHERE
    property_type = 'Căn hộ/Chung cư';

-- M18. Hình 4.18: tỷ lệ tin dưới 2 tỷ ở Củ Chi
-- Trên hình: 68,4%.
SELECT ROUND(
        100 * COUNT_IF (price_vnd < 2e9) / COUNT(*), 1
    ) AS phan_tram
FROM gold.ml_price_features
WHERE
    district = 'Huyện Củ Chi';

-- M19. Hình 4.19: số tin bán đăng trong tuần 16/11 đến 22/11
-- Trên hình: 4.399 tin.
SELECT COUNT(*) AS so_tin
FROM gold.fct_listing
WHERE
    is_market_eligible
    AND transaction_type = 'sale'
    AND posted_at >= '2026-11-16'
    AND posted_at < '2026-11-23';

-- M20. Hình 4.20: số tin đất đăng trong tuần 16/11 đến 22/11
-- Trên hình: 483 tin.
SELECT COUNT(*) AS so_tin
FROM gold.fct_listing f
    JOIN gold.dim_property_type pt ON f.property_type_key = pt.property_type_key
WHERE
    f.is_market_eligible
    AND pt.property_type = 'Đất'
    AND f.posted_at >= '2026-11-16'
    AND f.posted_at < '2026-11-23';

-- M21. Hình 4.21: tỷ trọng tin đất trong tuần 16/11 đến 22/11
-- Trên hình: 3,1%.
SELECT ROUND(
        100 * COUNT_IF (pt.property_type = 'Đất') / COUNT(*), 1
    ) AS phan_tram
FROM gold.fct_listing f
    JOIN gold.dim_property_type pt ON f.property_type_key = pt.property_type_key
WHERE
    f.is_market_eligible
    AND f.posted_at >= '2026-11-16'
    AND f.posted_at < '2026-11-23';

-- M22. Hình 4.22: giá/m2 nhà đăng tuần 16/11 đến 22/11
-- Trên hình: 108,2 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 108.2e6) AS re_hon,
    COUNT_IF (price_per_m2 > 108.2e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND posted_date BETWEEN '2026-11-16' AND '2026-11-22';

-- M23. Hình 4.23: số tin nhà bán đăng tuần 16/11 đến 22/11
-- Trên hình: cột nhà ở 3.117 tin.
SELECT COUNT(*) AS so_tin
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND posted_date BETWEEN '2026-11-16' AND '2026-11-22';

-- M24. Hình 4.24: giá chênh nhiều giữa các quận
-- Trên hình: quận cao nhất với nhà ở, hướng nhà gần bằng 0.
-- Chạy xong đổi district thành house_direction: giá các hướng gần như nhau.
SELECT district, ROUND(AVG(price_per_m2) / 1e6, 1) AS trieu_m2
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
GROUP BY
    district
ORDER BY trieu_m2 DESC;

-- M25. Hình 4.25: giá nhà 3 tầng, từ 50 đến dưới 80 m2
-- Trên hình: 6,7 tỷ. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_vnd < 6.7e9) AS re_hon,
    COUNT_IF (price_vnd > 6.7e9) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND total_floors = 3
    AND area_m2 >= 50
    AND area_m2 < 80;

-- M26. Hình 4.26: giá/m2 nhà ngang dưới 3,5 m
-- Trên hình: 132,7 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 132.7e6) AS re_hon,
    COUNT_IF (price_per_m2 > 132.7e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND width_m < 3.5;

-- M27. Hình 4.27: nhà mặt tiền đắt hơn nhà khác
-- Trên hình (so mọi nhà): +21,9%. Lấy giá dòng true chia giá dòng false.
SELECT
    is_frontage AS mat_tien,
    COUNT(*) AS so_tin,
    ROUND(
        percentile (price_per_m2, 0.5) / 1e6,
        1
    ) AS trieu_m2
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
GROUP BY
    is_frontage;

-- M28. Hình 4.28: giá/m2 nhà hướng Tây Bắc
-- Trên hình: 114,3 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 114.3e6) AS re_hon,
    COUNT_IF (price_per_m2 > 114.3e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Nhà ở'
    AND house_direction = 'Tây Bắc';

-- M29. Hình 4.29: giá căn hộ 2 phòng ngủ
-- Trên hình: 3,4 tỷ. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_vnd < 3.4e9) AS re_hon,
    COUNT_IF (price_vnd > 3.4e9) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Căn hộ/Chung cư'
    AND bedrooms = 2;

-- M30. Hình 4.30: giá/m2 căn hộ hoàn thiện cơ bản, chưa bàn giao
-- Trên hình: 63,2 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 63.2e6) AS re_hon,
    COUNT_IF (price_per_m2 > 63.2e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Căn hộ/Chung cư'
    AND furnishing = 'Hoàn thiện cơ bản'
    AND handover_status = 'Chưa bàn giao';

-- M31. Hình 4.31: dự án đắt nhất, Hà Đô Centrosa
-- Trên hình: 124,2 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 124.2e6) AS re_hon,
    COUNT_IF (price_per_m2 > 124.2e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_type = 'Căn hộ/Chung cư'
    AND district = 'Quận 10'
    AND project_name = 'Hà Đô Centrosa Garden';

-- M32. Hình 4.32: giá/m2 đất thổ cư dưới 60 m2
-- Trên hình: 69,6 triệu/m2. Đúng khi hai cột sau gần bằng nhau.
SELECT
    COUNT(*) AS so_tin,
    COUNT_IF (price_per_m2 < 69.6e6) AS re_hon,
    COUNT_IF (price_per_m2 > 69.6e6) AS dat_hon
FROM gold.ml_price_features
WHERE
    property_subtype = 'Đất thổ cư'
    AND area_m2 < 60;