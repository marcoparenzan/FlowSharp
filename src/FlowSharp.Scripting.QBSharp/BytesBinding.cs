using System.Buffers.Binary;
using System.IO.Compression;
using System.Text;

namespace FlowSharp.Scripting.QBSharp;

/// <summary>Binary helpers never modify input buffers. CRC16 is Modbus; CRC32 is IEEE.</summary>
public sealed class BytesBinding
{
    private static ReadOnlySpan<byte> Read(byte[] bytes, int offset, int size)
    {
        ArgumentNullException.ThrowIfNull(bytes);
        if (offset < 0 || offset > bytes.Length - size) throw new ArgumentOutOfRangeException(nameof(offset));
        return bytes.AsSpan(offset,size);
    }
    private static bool Big(string order) => order.ToUpperInvariant() switch { "BE" => true, "LE" => false, _ => throw new ArgumentException("Expected BE or LE.") };
    public int Length(byte[] bytes) => bytes.Length;
    public byte[] Slice(byte[] bytes, int offset, int length) => Read(bytes,offset,length < 0 ? throw new ArgumentOutOfRangeException(nameof(length)) : length).ToArray();
    public byte[] Concat(byte[] a, byte[] b) => [..a,..b];
    public string ToBase64(byte[] bytes) => Convert.ToBase64String(bytes);
    public byte[] FromBase64(string text) => Convert.FromBase64String(text);
    public string ToHex(byte[] bytes) => Convert.ToHexString(bytes);
    public byte[] FromHex(string text) => Convert.FromHexString(text);
    public string ToText(byte[] bytes) => new UTF8Encoding(false,true).GetString(bytes);
    public byte[] FromText(string text) => Encoding.UTF8.GetBytes(text);
    public short ReadInt16(byte[] b,int offset,string order) => Big(order) ? BinaryPrimitives.ReadInt16BigEndian(Read(b,offset,2)) : BinaryPrimitives.ReadInt16LittleEndian(Read(b,offset,2));
    public int ReadInt32(byte[] b,int offset,string order) => Big(order) ? BinaryPrimitives.ReadInt32BigEndian(Read(b,offset,4)) : BinaryPrimitives.ReadInt32LittleEndian(Read(b,offset,4));
    public long ReadInt64(byte[] b,int offset,string order) => Big(order) ? BinaryPrimitives.ReadInt64BigEndian(Read(b,offset,8)) : BinaryPrimitives.ReadInt64LittleEndian(Read(b,offset,8));
    public float ReadSingle(byte[] b,int offset,string order) => BitConverter.Int32BitsToSingle(ReadInt32(b,offset,order));
    public double ReadDouble(byte[] b,int offset,string order) => BitConverter.Int64BitsToDouble(ReadInt64(b,offset,order));
    public byte[] WriteInt16(byte[] b,int offset,short value,string order)
    {
        _ = Read(b,offset,2); var c=b.ToArray(); if(Big(order)) BinaryPrimitives.WriteInt16BigEndian(c.AsSpan(offset),value); else BinaryPrimitives.WriteInt16LittleEndian(c.AsSpan(offset),value); return c;
    }
    public byte[] WriteInt32(byte[] b,int offset,int value,string order)
    {
        _ = Read(b,offset,4); var c=b.ToArray(); if(Big(order)) BinaryPrimitives.WriteInt32BigEndian(c.AsSpan(offset),value); else BinaryPrimitives.WriteInt32LittleEndian(c.AsSpan(offset),value); return c;
    }
    public byte[] WriteInt64(byte[] b,int offset,long value,string order)
    {
        _ = Read(b,offset,8); var c=b.ToArray(); if(Big(order)) BinaryPrimitives.WriteInt64BigEndian(c.AsSpan(offset),value); else BinaryPrimitives.WriteInt64LittleEndian(c.AsSpan(offset),value); return c;
    }
    public byte[] WriteSingle(byte[] b,int offset,float value,string order) => WriteInt32(b,offset,BitConverter.SingleToInt32Bits(value),order);
    public byte[] WriteDouble(byte[] b,int offset,double value,string order) => WriteInt64(b,offset,BitConverter.DoubleToInt64Bits(value),order);
    public ushort Crc16(byte[] b)
    {
        ushort crc=0xffff; foreach(var x in b) { crc^=x; for(var i=0;i<8;i++) crc=(ushort)((crc&1)!=0 ? (crc>>1)^0xa001 : crc>>1); } return crc;
    }
    public uint Crc32(byte[] b)
    {
        uint crc=0xffffffff; foreach(var x in b) { crc^=x; for(var i=0;i<8;i++) crc=(crc&1)!=0 ? (crc>>1)^0xedb88320 : crc>>1; } return ~crc;
    }
    public byte[] Gzip(byte[] b)
    {
        using var result=new MemoryStream(); using(var zip=new GZipStream(result,CompressionLevel.Fastest,true)) zip.Write(b); return result.ToArray();
    }
    public byte[] Gunzip(byte[] b)
    {
        using var input=new MemoryStream(b); using var zip=new GZipStream(input,CompressionMode.Decompress); using var output=new MemoryStream();
        byte[] chunk=new byte[8192]; int count;
        while((count=zip.Read(chunk))>0) { if(output.Length+count>16*1024*1024) throw new InvalidDataException("Decompressed payload exceeds 16 MiB."); output.Write(chunk,0,count); } return output.ToArray();
    }
}
