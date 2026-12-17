import http from "node:http";
import crypto from "node:crypto";

const port = Number(process.env.MOCK_115_PORT || 19090);
const publicBase = (process.env.MOCK_115_PUBLIC_BASE || `http://host.docker.internal:${port}`).replace(/\/+$/, "");

const nodes = new Map();
const children = new Map();
const parents = new Map();
const recycle = new Map([
  ["rb1", { id: "rb1", file_name: "已删除-旧视频.mp4", dtime: "1797000000", size: "1048576" }],
]);
const offlineTasks = new Map([
  ["mockhash", {
    info_hash: "mockhash",
    status: 2,
    percentDone: 100,
    name: "ABC-001.mp4",
    size: 6,
  }],
]);
let nextId = 1000;
const pngPixel = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9Y9ZQmcAAAAASUVORK5CYII=",
  "base64"
);

function folder(id, name) {
  return {
    fid: String(id),
    file_id: String(id),
    fn: name,
    file_name: name,
    file_category: "0",
    fs: "0",
    size: "0",
    pc: "",
    pick_code: "",
    is_dir: true,
  };
}

function file(id, name, size = 6) {
  return {
    fid: String(id),
    file_id: String(id),
    fn: name,
    file_name: name,
    file_category: "1",
    fs: String(size),
    size: String(size),
    pc: `pick-${id}`,
    pick_code: `pick-${id}`,
    is_dir: false,
  };
}

function add(node, parentId) {
  const id = String(node.file_id);
  const pid = String(parentId);
  nodes.set(id, node);
  parents.set(id, pid);
  if (!children.has(pid)) children.set(pid, []);
  children.get(pid).push(id);
}

function list(cid) {
  return (children.get(String(cid)) || []).map((id) => nodes.get(id)).filter(Boolean);
}

function detach(id) {
  const parent = parents.get(id);
  if (parent == null) return;
  const rows = children.get(parent) || [];
  children.set(parent, rows.filter((x) => x !== id));
  parents.delete(id);
}

function removeRecursive(id) {
  if (!nodes.has(id)) return;
  for (const child of [...(children.get(id) || [])]) removeRecursive(child);
  children.delete(id);
  detach(id);
  nodes.delete(id);
}

function cloneRecursive(id, newParent) {
  const source = nodes.get(id);
  if (!source) return "";
  const copy = { ...source };
  copy.file_id = String(nextId++);
  copy.fid = copy.file_id;
  if (copy.pc) copy.pc = `pick-${copy.file_id}`;
  if (copy.pick_code) copy.pick_code = `pick-${copy.file_id}`;
  add(copy, newParent);
  for (const child of [...(children.get(id) || [])]) cloneRecursive(child, copy.file_id);
  return copy.file_id;
}

function moveOne(id, target) {
  detach(id);
  parents.set(id, String(target));
  if (!children.has(String(target))) children.set(String(target), []);
  children.get(String(target)).push(id);
}

function readBody(req) {
  return new Promise((resolve) => {
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", () => resolve(body));
  });
}

function form(body) {
  return new URLSearchParams(body);
}

// 初始目录树。mock 根目录保留 ABC-001.mp4，用于基础 STRM/播放测试。
add(folder("1", "mock"), "0");
add(folder("10", "Zpool"), "0");
add(folder("11", "movies"), "10");
add(folder("12", "mov"), "11");
add(folder("13", "mov-A1"), "12");
add(folder("16", "mov-A2"), "12");
add(folder("14", "彩月七緒"), "13");
add(folder("17", "桃園怜奈"), "16");
add(file("123", "ABC-001.mp4", 6), "1");
// 超长文件名回归：Linux 单段上限 255 字节，直接写 .strm 会 ENAMETOOLONG，必须截断。
add(folder("30", "longnames"), "0");
add(file("31", "LONGTEST-" + "A".repeat(260) + ".mp4", 1048576), "30");

// 演员目录内的「残留番号文件夹」，用于验证原生 115 的整理、清理、改名和 STRM。
add(folder("20", "ABC-001"), "14");
add(file("21", "abc-001.mp4", 1288490188), "20");
add(file("22", "ABC-001-C.mp4", 943718400), "20");
add(file("23", "最新地址.jpg", 1024), "20");
add(file("24", "readme.txt", 128), "20");
add(file("25", "sample.mp4", 10485760), "20");
add(file("26", "JUR-919.mp4", 1073741824), "14");

function videoBody(res) {
  res.writeHead(200, {
    "content-type": "video/mp4",
    "content-length": "6",
    "accept-ranges": "bytes",
  });
  res.end("abcdef");
}

const server = http.createServer((req, res) => {
  const u = new URL(req.url, `http://127.0.0.1:${port}`);
  const send = (obj, status = 200) => {
    res.writeHead(status, { "content-type": "application/json" });
    res.end(JSON.stringify(obj));
  };
  const path = u.pathname.replace(/^\/emby(?=\/)/i, "");

  if (path === "/System/Info") {
    return send({ ServerName: "Mock Emby", Version: "4.8.0" });
  }
  if (path === "/System/Info/Public") {
    return send({ ServerName: "Mock Emby", Version: "4.8.0" });
  }
  if (path === "/ScheduledTasks") {
    return send([
      { Id: "refresh-library", Name: "扫描媒体库", Key: "RefreshLibrary" },
    ]);
  }
  if (/^\/ScheduledTasks\/Running\/refresh-library$/i.test(path)) {
    res.writeHead(204);
    return res.end();
  }
  if (path === "/Library/Refresh") {
    res.writeHead(204);
    return res.end();
  }
  if (path === "/Users/AuthenticateByName") {
    return send({ AccessToken: "mock-token", User: { Name: "mock" } });
  }
  if (path === "/Persons") {
    const term = String(u.searchParams.get("SearchTerm") || "").trim();
    const people = [
      { Id: "p-cai", Name: "彩月七緒", Overview: "Mock biography", PremiereDate: "1998-07-07T00:00:00Z", ProductionYear: 1998, ImageTags: { Primary: "tag-cai" } },
      { Id: "p-mom", Name: "桃園怜奈", Overview: "Mock profile", PremiereDate: "1995-03-03T00:00:00Z", ProductionYear: 1995, ImageTags: { Primary: "tag-mom" } },
    ];
    const items = people.filter((p) => !term || p.Name.includes(term));
    return send({ Items: items, TotalRecordCount: items.length });
  }
  if (path === "/Items") {
    return send({ Items: [], TotalRecordCount: 4 });
  }
  const personImage = path.match(/^\/Items\/([^/]+)\/Images\/Primary$/i);
  if (personImage) {
    res.writeHead(200, { "content-type": "image/png", "content-length": String(pngPixel.length) });
    return res.end(pngPixel);
  }
  if (path === "/open/user/info") {
    return send({
      state: true,
      code: 0,
      data: {
        user_id: 115001,
        user_name: "Mock115",
        rt_space_info: {
          all_total: { size: 1000 },
          all_use: { size: 750 },
        },
        vip_info: { level_name: "年费VIP" },
      },
    });
  }
  if (path === "/open/ufile/files") {
    const cid = u.searchParams.get("cid") || "0";
    const data = list(cid);
    return send({ state: true, code: 0, count: data.length, data });
  }
  if (path === "/open/folder/get_info") {
    const id = u.searchParams.get("file_id") || "123";
    const info = nodes.get(String(id));
    return info
      ? send({ state: true, code: 0, data: info })
      : send({ state: false, code: 404, message: "not found" }, 404);
  }
  if (path === "/open/folder/add") {
    readBody(req).then((body) => {
      const p = form(body);
      const id = String(nextId++);
      const node = folder(id, p.get("file_name") || "新建文件夹");
      add(node, p.get("pid") || "0");
      send({ state: true, code: 0, data: node });
    });
    return;
  }
  if (path === "/open/ufile/update") {
    readBody(req).then((body) => {
      const p = form(body);
      const id = String(p.get("file_id") || "");
      const node = nodes.get(id);
      if (!node) return send({ state: false, code: 404, message: "not found" }, 404);
      const name = p.get("file_name") || node.file_name;
      node.fn = name;
      node.file_name = name;
      send({ state: true, code: 0, data: {} });
    });
    return;
  }
  if (path === "/open/ufile/move") {
    readBody(req).then((body) => {
      const p = form(body);
      const target = p.get("to_cid") || "0";
      for (const id of String(p.get("file_ids") || "").split(",").filter(Boolean)) {
        if (nodes.has(id)) moveOne(id, target);
      }
      send({ state: true, code: 0, data: {} });
    });
    return;
  }
  if (path === "/open/ufile/copy") {
    readBody(req).then((body) => {
      const p = form(body);
      const target = p.get("pid") || "0";
      for (const id of String(p.get("file_id") || "").split(",").filter(Boolean)) {
        if (nodes.has(id)) cloneRecursive(id, target);
      }
      send({ state: true, code: 0, data: {} });
    });
    return;
  }
  if (path === "/open/ufile/delete") {
    readBody(req).then((body) => {
      const p = form(body);
      for (const id of String(p.get("file_ids") || "").split(",").filter(Boolean)) {
        removeRecursive(id);
      }
      send({ state: true, code: 0, data: {} });
    });
    return;
  }
  if (path === "/open/ufile/downurl") {
    return send({
      state: true,
      code: 0,
      data: {
        url: `${publicBase}/video.mp4`,
        file_name: "ABC-001.mp4",
        file_size: 6,
      },
    });
  }
  if (path === "/open/refreshToken") {
    return send({
      state: true,
      code: 0,
      data: {
        access_token: "mock-access-2",
        refresh_token: "mock-refresh-2",
        expires_in: 7200,
      },
    });
  }
  if (path === "/open/offline/add_task_urls") {
    readBody(req).then((body) => {
      const p = form(body);
      const urls = String(p.get("urls") || "")
        .split(/\r?\n/)
        .map((s) => s.trim())
        .filter(Boolean);
      const items = urls.map((url) => {
        const btih = url.match(/btih:([^&]+)/i);
        const hash = btih
          ? decodeURIComponent(btih[1]).toLowerCase()
          : crypto.createHash("sha1").update(url).digest("hex");
        const dn = url.match(/[?&]dn=([^&]+)/i);
        const name = dn ? decodeURIComponent(dn[1].replace(/\+/g, " ")) : "离线任务";
        offlineTasks.set(hash, {
          info_hash: hash,
          status: 2,
          percentDone: 100,
          name,
          size: 6,
        });
        return {
          state: true,
          code: 0,
          message: "ok",
          info_hash: hash,
          url,
        };
      });
      send({
        state: true,
        code: 0,
        data: items,
      });
    });
    return;
  }
  if (path === "/open/offline/get_task_list") {
    return send({
      state: true,
      code: 0,
      data: {
        tasks: [...offlineTasks.values()],
        page: 1,
        page_count: 1,
      },
    });
  }
  if (path === "/open/offline/del_task") {
    readBody(req).then((body) => {
      const p = form(body);
      const hash = String(p.get("info_hash") || "");
      if (hash) offlineTasks.delete(hash);
      send({ state: true, code: 0, data: {} });
    });
    return;
  }
  if (path === "/open/rb/list") {
    const data = {
      count: recycle.size,
      offset: Number(u.searchParams.get("offset") || 0),
      limit: Number(u.searchParams.get("limit") || 100),
      rb_pass: 0,
    };
    for (const [id, item] of recycle) data[id] = item;
    return send({ state: true, code: 0, data });
  }
  if (path === "/open/rb/del") {
    readBody(req).then((body) => {
      const p = form(body);
      for (const id of String(p.get("tid") || "").split(",").filter(Boolean)) recycle.delete(id);
      send({ state: true, code: 0, data: {} });
    });
    return;
  }

  const playbackInfo = path.match(/^\/Items\/([^/]+)\/PlaybackInfo$/i);
  if (playbackInfo) {
    return send({
      ItemId: playbackInfo[1],
      MediaSources: [
        {
          Id: "mediasource_123",
          Path: "/mnt/strm/litepan/integration-mock/ABC-001.strm",
          Protocol: "File",
          MediaStreams: [
            {
              Type: "Video",
              Language: null,
              DisplayLanguage: null,
              Title: null,
              DisplayTitle: null,
            },
          ],
        },
      ],
    });
  }
  const item = path.match(/^\/Items\/([^/]+)$/i);
  if (item) {
    return send({ Id: item[1], Path: "/mnt/strm/litepan/integration-mock/ABC-001.strm" });
  }
  const stream = path.match(/^\/Videos\/([^/]+)\/(stream|original)(?:\.\w+)?$/i);
  if (stream) {
    return videoBody(res);
  }
  if (path === "/video.mp4") {
    return videoBody(res);
  }
  send({ state: false, code: 404, message: `mock missing ${u.pathname}` }, 404);
});

server.listen(port, "0.0.0.0", () => {
  console.log(`mock 115/emby listening ${port}, publicBase=${publicBase}`);
});
