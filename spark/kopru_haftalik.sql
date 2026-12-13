-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.
CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru, b.tarih, b.saat, b.ort_arac,
       g.ort_arac AS gecen_hafta,
       round(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
  ON g.kopru = b.kopru
 AND g.saat = b.saat
 AND g.tarih = date_sub(b.tarih, 7);

SELECT count(*) AS satir, min(tarih) AS ilk, max(tarih) AS son FROM lake.gold.kopru_haftalik;


-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.
SELECT kopru, round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;


-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap: BroadcastHashJoin. EXPLAIN planında "BroadcastHashJoin [kopru, saat, date_sub(tarih, 7)], [kopru, saat, tarih],
-- Inner, BuildRight" satırı ve altında "BroadcastExchange HashedRelationBroadcastMode" satırı var. Sağ taraf (g) her
-- çalışana kopyalanıyor. Nedeni boyut: lake.gold.kopru_saatlik.files tablosuna göre gold tablosu tek dosya, 40.083
-- satır, yaklaşık 209 KB. Bu, Spark'ın broadcast eşiği olan 10 MB'ın (spark.sql.autoBroadcastJoinThreshold) çok altında;
-- küçük tarafı kopyalamak iki tarafı köprü ve saate göre karıştırıp sıralamaktan (SortMergeJoin) ucuz.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap: 1 dosya, ortalama 260,9 KB (37.226 satır). Partition eklemezdim. Uygulama 4'te gold tablosunun tarihe göre
-- partition'lı kopyası (kopru_saatlik_gunluk) 343 dosyaya bölündü, dosya başına ortalama 3 KB; partition'sız gold tablosu
-- ise tek dosya, 209 KB. Bu boyutta partition sorguyu hızlandırmaz, küçük dosya sorununu yaratır: Spark veriyi okumaktan
-- çok yüzlerce dosyayı açmaya zaman harcar. Partition, her klasörde yüzlerce MB veri olduğunda kazandırır.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap: Yavuz Sultan Selim Köprüsü. Gece 03.00'te trafiği haftadan haftaya ortalama 13,1 araç oynuyor; sıradaki
-- Haliç Köprüsü 7,2, 15 Temmuz Şehitler 6,0, Fatih Sultan Mehmet 5,5, Galata 4,5. Bakım ekibi geçen haftanın gece
-- trafiğine en az Yavuz Sultan Selim'de, en çok Galata Köprüsü'nde güvenebilir.
