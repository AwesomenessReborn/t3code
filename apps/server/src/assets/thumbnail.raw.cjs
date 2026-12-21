// oxlint-disable unicorn/require-post-message-target-origin -- Worker thread messages have no target origin.
const { createRequire } = require("node:module");
const { parentPort, workerData } = require("node:worker_threads");
const { inflateSync } = require("node:zlib");
const { PhotonImage } = createRequire(workerData)("@silvia-odwyer/photon-node");

// About two pixels per point in every client's tile: 160 points tall on a desktop, half the width
// of a phone or tablet.
const THUMBNAIL_PIXELS = 300_000;

// An animation would stand still. A turned PNG can also say so behind its pixels.
const isPlainImage = (file) =>
  (file[0] === 0x89 || file[0] === 0xff) &&
  !file.includes("acTL") &&
  !file.includes("eXIf", file.indexOf("IDAT"));

/** Adds the colour profile of the file. Without it, a screenshot from a Mac looks pale. */
const withProfile = (jpeg, file) => {
  const isPng = file[0] === 0x89;
  const start = isPng
    ? file.subarray(0, file.indexOf("IDAT")).indexOf("iCCP")
    : file.indexOf("ICC_PROFILE\0\x01\x01");
  if (start < 0) return jpeg;
  const profile = isPng
    ? inflateSync(file.subarray(file.indexOf(0, start) + 2), { maxOutputLength: 65_000 })
    : file.subarray(start + 14, start - 2 + file.readUInt16BE(start - 2));
  // One for grey or for print does not fit.
  if (profile.toString("latin1", 16, 20) !== "RGB ") return jpeg;
  const head = Buffer.from("\xff\xe2\0\0ICC_PROFILE\0\x01\x01", "latin1");
  head.writeUInt16BE(head.length - 2 + profile.length, 2);
  // Photon's own header has 20 bytes and comes first.
  return Buffer.concat([jpeg.subarray(0, 20), head, profile, jpeg.subarray(20)]);
};

parentPort.on("message", ({ bytes, width: fromWidth, height: fromHeight }) => {
  const file = Buffer.from(bytes.buffer);
  const scale = Math.sqrt(THUMBNAIL_PIXELS / (fromWidth * fromHeight));
  if (scale > 0.75 || !isPlainImage(file)) {
    parentPort.postMessage(null);
    return;
  }
  const image = PhotonImage.new_from_byteslice(bytes);
  if (image.get_width() !== fromWidth || image.get_height() !== fromHeight) {
    throw new Error("The image has another size than its header says.");
  }
  const from = image.get_raw_pixels();
  image.free();
  const width = Math.max(1, Math.round(fromWidth * scale));
  const height = Math.max(1, Math.round(fromHeight * scale));
  const pixels = new Uint8Array(width * height * 4);
  let opaque = true;
  // Each pixel is the average of the ones it replaces. Photon's own resize takes three times as long.
  for (let y = 0, top = 0, at = 0; y < height; y++) {
    const bottom = Math.floor(((y + 1) * fromHeight) / height);
    for (let x = 0, left = 0; x < width; x++) {
      const right = Math.floor(((x + 1) * fromWidth) / width);
      let red = 0;
      let green = 0;
      let blue = 0;
      let alpha = 0;
      for (let row = top; row < bottom; row++) {
        const end = (row * fromWidth + right) * 4;
        for (let i = (row * fromWidth + left) * 4; i < end; i += 4) {
          red += from[i];
          green += from[i + 1];
          blue += from[i + 2];
          alpha += from[i + 3];
        }
      }
      const count = (bottom - top) * (right - left);
      opaque &&= alpha === count * 255;
      pixels[at++] = red / count;
      pixels[at++] = green / count;
      pixels[at++] = blue / count;
      pixels[at++] = 255;
      left = right;
    }
    top = bottom;
  }
  const small = new PhotonImage(pixels, width, height);
  // A JPEG cannot be see-through, and below quality 75 light greys get a tint.
  parentPort.postMessage(opaque ? withProfile(small.get_bytes_jpeg(75), file) : null);
  small.free();
});
parentPort.postMessage("ready");
