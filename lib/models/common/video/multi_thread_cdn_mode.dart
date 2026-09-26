// Node lists from https://github.com/MrTangLuyao/Bilibili-thread-ripper (src/cdn-resolver.js)
enum MultiThreadCdnMode {
  mainland('大陆 CDN', [
    'upos-sz-mirrorali.bilivideo.com',
    'upos-sz-mirrorhw.bilivideo.com',
    'upos-sz-mirrorbos.bilivideo.com',
    'upos-sz-mirror08c.bilivideo.com',
    'upos-sz-mirrorbd.bilivideo.com',
    'upos-sz-mirror14b.bilivideo.com',
    'upos-sz-estgoss.bilivideo.com',
    'upos-sz-mirrorcos.bilivideo.com',
  ]),
  overseas('海外 CDN', [
    'upos-sz-mirrorcosov.bilivideo.com',
    'upos-sz-mirroraliov.bilivideo.com',
    'cn-hk-eq-01-01.bilivideo.com',
    'cn-hk-eq-01-03.bilivideo.com',
  ]),
  ;

  final String desc;
  final List<String> hosts;

  const MultiThreadCdnMode(this.desc, this.hosts);
}
