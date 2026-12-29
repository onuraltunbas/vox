# Legal Disclaimer, Terms of Use, and Limitation of Liability

*Last updated: December 29, 2026*

This document sets forth the legal terms, disclaimers, and limitation of liability governing the **VOX** open-source software project (including `vox-client`, `vox-server`, `vox-shared`, and the web client) as well as any public relay endpoint operated in connection with the project. By downloading, compiling, running, hosting, or accessing VOX, you acknowledge and agree to these terms in full.

---

## 1. English — Legal Notice & Terms of Use

### 1.1 Open-Source Software Provided "AS IS"
VOX is free and open-source software distributed under the dual terms of the [MIT License](LICENSE-MIT) and the [Apache License, Version 2.0](LICENSE-APACHE). To the maximum extent permitted by applicable law, the software and any accompanying services are provided **"AS IS"** and **"AS AVAILABLE"**, without warranty of any kind, express or implied, including without limitation warranties of merchantability, fitness for a particular purpose, non-infringement, uninterrupted availability, or security.

### 1.2 Zero Liability for User Communications and Conduct
VOX is a neutral, general-purpose real-time voice communication tool. **The original author (Onur Altunbaş), maintainers, and contributors assume zero civil, criminal, administrative, or financial responsibility or liability for any speech, statements, actions, agreements, or conduct of users communicating through VOX.**

- Every participant is **solely and personally responsible** under applicable law for everything they say, transmit, or facilitate while using the software.
- The author and contributors do not endorse, verify, moderate, supervise, or control user conversations and cannot be held liable for defamation, harassment, threats, fraud, intellectual property infringement, unlawful coordination, or any other wrongful act committed by users.

### 1.3 Ephemeral Relay Architecture, Zero Recording, and Encryption
- **No Audio Recording or Storage:** Official VOX software and its public relay server **never record, store, archive, transcribe, or analyze** voice audio. Voice packets exist strictly as transient encrypted datagrams in volatile memory (`RAM`) for real-time packet forwarding and are discarded immediately upon transmission.
- **No Accounts or Identity Profiling:** VOX operates without user accounts, phone numbers, email addresses, or persistent user profiles. Display names are chosen ephemerally per session by each participant.
- **End-to-End Encryption (E2EE):** When a room password is set on desktop clients, the ChaCha20-Poly1305 room encryption key is derived locally on participant devices (`SHA-256` over room code and password) and is never transmitted to the relay server, making the server technically incapable of decrypting voice payloads.

### 1.4 Acceptable Use and Legal Compliance
You agree to use VOX strictly in compliance with all local, national, and international laws and regulations applicable in your jurisdiction. You must not use VOX or any public VOX relay to:
1. Engage in, promote, or coordinate any unlawful, fraudulent, threatening, abusive, or criminal activity;
2. Violate the privacy, intellectual property, or legal rights of third parties (including unauthorized recording of other participants without their consent where prohibited by law);
3. Attack, flood, probe, reverse-proxy abuse, or disrupt any VOX relay server or network infrastructure.

### 1.5 Voluntary Best-Effort Public Relay
Any default relay endpoint reachable by official VOX builds is provided voluntarily on a non-commercial, best-effort basis as a pure technical conduit (*mere conduit*):
- Automated network defenses (connection rate limits, packet rate limits, and temporary brute-force lockouts) operate purely at the transport layer to protect server stability.
- The maintainer reserves the right to restrict abusive network traffic or modify, suspend, or discontinue the public relay at any time without prior notice or liability. Anyone may self-host an independent `vox-server` instance under the open-source licenses.

### 1.6 Limitation of Liability and Indemnification
In no event shall the author, copyright holders, or contributors be liable for any direct, indirect, incidental, special, exemplary, or consequential damages (including loss of data, business interruption, reputational harm, or third-party claims) arising out of or in connection with the use or inability to use VOX. You agree to hold harmless and indemnify the author and contributors from any claims, liabilities, or legal expenses arising out of your misuse of the software or violation of applicable law.

---

## 2. Türkçe — Yasal Uyarı, Kullanım Koşulları ve Sorumluluk Reddi

VOX masaüstü uygulamasını, sunucu yazılımını, kaynak kodlarını veya web istemcisini indirerek, derleyerek ya da kullanarak aşağıdaki koşulları peşinen kabul etmiş sayılırsınız.

### 2.1 Açık Kaynak Lisansı ve "Olduğu Gibi" Sunum
VOX, [MIT Lisansı](LICENSE-MIT) ve [Apache Lisansı 2.0](LICENSE-APACHE) kapsamında ücretsiz olarak dağıtılan açık kaynaklı bir yazılımdır. Yürürlükteki hukukun izin verdiği azami ölçüde yazılım ve bağlantılı ağ altyapısı, kesintisizlik, belirli bir amaca uygunluk veya hatasızlık taahhüdü olmaksızın **"OLDUĞU GİBİ" (AS IS)** sunulmaktadır.

### 2.2 Kullanıcı Konuşmaları ve Eylemleri İçin Tam Sorumluluk Reddi
VOX, yalnızca kullanıcılar arasında anlık ses paketlerini iletmek amacıyla geliştirilmiş tarafsız ve genel amaçlı bir teknik iletişim aracıdır. **Yazılımın geliştiricisi (Onur Altunbaş) ve katkıda bulunanlar; VOX üzerinden gerçekleştirilen hiçbir sesli görüşmenin içeriğinden, kullanıcıların beyanlarından, paylaşımlarından, tutumlarından veya yazılımı kullanım biçimlerinden hukuki, cezai, idari ya da mali olarak hiçbir şekilde sorumlu tutulamaz.**

- Ceza sorumluluğunun şahsiliği ilkesi (5237 sayılı TCK m. 20) ve genel hukuk hükümleri uyarınca, görüşmeler sırasında sarf edilen her türlü söz, beyan ve gerçekleştirilen her türlü eylemden **yalnızca ilgili kullanıcının bizzat kendisi sorumludur**.
- Geliştirici; kullanıcıların kurduğu özel odaları denetlemez, yönetmez, doğrulamaz ve kullanıcılar arasındaki anlaşmazlıklarda, hakaret, tehdit, dolandırıcılık, telif hakkı ihlali veya sair hukuka aykırı fiillerde hiçbir surette taraf ya da sorumlu değildir.

### 2.3 Kayıt Tutmama, Hesapsız Mimari ve Teknik İletim (Salt İletici Konumu)
- **Ses Kaydı ve İçerik Depolama Yoktur:** VOX istemcisi ve sunucusu **hiçbir sesli konuşmayı kaydetmez, diske yazmaz, arşivlemez, metne dönüştürmez veya dinlemez**. Ses verileri yalnızca anlık yönlendirme amacıyla geçici bellekte (`RAM`) şifreli paketler halinde işlenir ve iletildiği anda silinir.
- **Üyelik ve Kimlik Kaydı Yoktur:** Uygulama e-posta, telefon numarası veya hesap kaydı talep etmez.
- **Uçtan Uca Şifreleme (E2EE):** Masaüstü istemcilerde parola belirlenen odalarda şifreleme anahtarı doğrudan kullanıcı cihazlarında yerel olarak türetilir (`SHA-256` + `ChaCha20-Poly1305`); sunucu bu anahtara sahip olmadığı için ses paketlerinin içeriğini teknik olarak çözemez.
- 5651 sayılı Kanun ve uluslararası elektronik haberleşme ilkeleri çerçevesinde anlık paket yönlendirici teknik altyapı, içerik sağlayıcı olmayıp kullanıcılar tarafından üretilen anlık içeriği önceden bilme veya kontrol etme imkanına sahip değildir.

### 2.4 Hukuka Uygun Kullanım Yükümlülüğü
Kullanıcılar, VOX'u Türkiye Cumhuriyeti mevzuatına ve bulundukları ülkenin yürürlükteki tüm yasalarına uygun biçimde kullanmakla yükümlüdür. Yazılımın yasa dışı faaliyetler, üçüncü kişilerin haklarının ihlali, diğer katılımcıların rızası dışında izinsiz ses kaydı alınması veya sunucu/ağ altyapısına yönelik kötüye kullanım (flood, DDoS, yetkisiz erişim denemesi vb.) amacıyla kullanılması kesinlikle yasaktır.

### 2.5 Gönüllü Sunucu Hizmeti ve Zarar Sorumluluğunun Sınırlandırılması
Resmi istemci derlemelerinin bağlandığı varsayılan aktarım sunucusu ticari bir taahhüt olmaksızın gönüllü olarak çalıştırılmaktadır; kötüye kullanımı önlemek amacıyla otomatik hız sınırlama mekanizmaları içerir ve herhangi bir bildirim yapılmaksızın durdurulabilir veya sınırlandırılabilir. Yazılımın kullanımından veya kullanılamamasından doğabilecek doğrudan ya da dolaylı hiçbir zarardan geliştirici sorumlu tutulamaz.
