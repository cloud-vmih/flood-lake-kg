export function Methods() {
  const source = (href: string, label: string) => <a href={href} target="_blank" rel="noreferrer">{label}</a>;
  return <article className="inventory-page methods-page" aria-label="Phương pháp tính">
    <h2>Phương pháp tính</h2>
    <section>
      <h3>Mưa theo lưu vực và cửa sổ 1, 3, 6 giờ</h3>
      <p className="formula">Pᵦ = Σ(wᵢ · Pᵢ) / Σwᵢ</p>
      <p><var>wᵢ</var> là phần diện tích lưu vực giao ô lưới i. Chỉ dùng phần giao có dữ liệu hợp lệ,
        rồi cộng các khoảng mưa liên tiếp của cùng nguồn để tính lượng tích lũy.</p>
      <p>{source("https://persiann.eng.uci.edu/", "Nguồn PDIR‑Now · CHRS")} ·{" "}
        {source("https://sharaku.eorc.jaxa.jp/GSMaP/", "Nguồn GSMaP · JAXA")}</p>
    </section>
    <section>
      <h3>Mưa dư SCS–CN</h3>
      <p>CN nền lấy theo nhóm đất thủy văn và lớp phủ. Bản Live PDIR thử nghiệm dùng CN II và khởi tạo đợt mưa
        sau 5 giờ liên tiếp có mưa 0 mm trong chuỗi đọc lùi 48 giờ.</p>
      <p className="formula">S = 25.400 / CN − 254&nbsp;&nbsp;·&nbsp;&nbsp; Iₐ = 0,2 × S</p>
      <p className="formula">E(P) = 0 khi P ≤ Iₐ · E(P) = (P − Iₐ)² / (P − Iₐ + S) khi P &gt; Iₐ</p>
      <p>P và E là mưa và mưa dư tích lũy từ đầu đợt, đơn vị mm. Mưa dư từng giờ bằng E ở cuối giờ trừ E ở đầu giờ.
        Hệ thống cộng các phần tăng để tính mưa dư 3 giờ.</p>
      <p>{source("https://www.hydrocad.net/pdf/TR-55%20Manual.pdf#page=11", "USDA SCS · TR‑55, chương 2")}</p>
    </section>
    <section>
      <h3>Ngưỡng đánh giá</h3>
      <p>Live PDIR‑Now dùng P99 của mưa 1/3/6 giờ và P95 của mưa dư 3 giờ theo lưu vực trong tháng 6–9.
        Ít nhất một cửa sổ vượt P99 tạo tín hiệu mưa. Mưa dư vượt P95 là tín hiệu thứ hai.
        Cùng vượt thì gắn mức Ưu tiên rà soát, một tín hiệu vượt thì gắn mức Theo dõi.
        Policy A hồi cứu của release theo mùa dùng mưa dư và runoff bề mặt.</p>
      <p>{source("https://www.itl.nist.gov/div898/handbook/prc/section2/prc262.htm", "NIST · Phân vị thống kê")} ·{" "}
        {source("https://etrp.wmo.int/pluginfile.php/99343/mod_resource/content/1/FLASH%20FOOD%20GUIDANCE.pdf",
          "WMO · Bối cảnh Flash Flood Guidance")}</p>
    </section>
    <section>
      <h3>Tác động và định tuyến</h3>
      <p>KG nối lưu vực với đoạn đường, điểm giao đường–sông và công trình để giải thích phơi nhiễm.
        Thuật toán Dijkstra ưu tiên ít mét qua lưu vực cần rà soát, rồi ít mét qua toàn vùng cảnh báo,
        sau đó mới xét thời gian. ETA cộng thời gian từng cạnh theo tốc độ profile và hạn chế có hiệu lực.</p>
      <p>{source("https://doi.org/10.1007/BF01386390", "Dijkstra (1959) · Bài báo gốc")}</p>
    </section>
  </article>;
}
