using FlowSharp.Scripting.QBSharp;

namespace FlowSharp.Tests;
public sealed class BytesTests
{
    [Theory][InlineData("BE")][InlineData("LE")]
    public void NumericRoundtripsAreCopyOnWrite(string order)
    {
        var b=new BytesBinding();byte[] zeros=new byte[8];
        Assert.Equal(short.MinValue,b.ReadInt16(b.WriteInt16(zeros,1,short.MinValue,order),1,order));
        Assert.Equal(int.MinValue,b.ReadInt32(b.WriteInt32(zeros,1,int.MinValue,order),1,order));
        Assert.Equal(long.MinValue,b.ReadInt64(b.WriteInt64(zeros,0,long.MinValue,order),0,order));
        Assert.Equal(12.5f,b.ReadSingle(b.WriteSingle(zeros,0,12.5f,order),0,order));
        Assert.Equal(double.MaxValue,b.ReadDouble(b.WriteDouble(zeros,0,double.MaxValue,order),0,order));Assert.Equal(new byte[8],zeros);
    }
    [Fact]
    public void BoundsEndianEmptyEncodingChecksumsCompression()
    {
        var b=new BytesBinding();Assert.Throws<ArgumentOutOfRangeException>(()=>b.ReadInt16([],0,"BE"));Assert.Throws<ArgumentOutOfRangeException>(()=>b.ReadInt32(new byte[4],-1,"BE"));
        Assert.Throws<ArgumentOutOfRangeException>(()=>b.ReadInt64(new byte[8],1,"LE"));Assert.Throws<ArgumentOutOfRangeException>(()=>b.Slice([],0,-1));Assert.Empty(b.Slice([],0,0));
        Assert.Throws<ArgumentException>(()=>b.ReadSingle(new byte[4],0,"other"));Assert.Equal(0x01020304,b.ReadInt32([1,2,3,4],0,"BE"));Assert.Equal(0x04030201,b.ReadInt32([1,2,3,4],0,"LE"));
        var data=b.FromText("123456789");Assert.Equal((ushort)0x4b37,b.Crc16(data));Assert.Equal(0xcbf43926u,b.Crc32(data));
        Assert.Equal(data,b.FromHex(b.ToHex(data)));Assert.Equal(data,b.FromBase64(b.ToBase64(data)));Assert.Equal("123456789",b.ToText(data));
        Assert.Equal(data,b.Gunzip(b.Gzip(data)));Assert.Empty(b.Gunzip(b.Gzip([])));Assert.Equal(new byte[]{1,2,3},b.Concat([1],[2,3]));
        Assert.Throws<FormatException>(()=>b.FromHex("zz"));Assert.Throws<FormatException>(()=>b.FromBase64("!!"));Assert.Throws<System.Text.DecoderFallbackException>(()=>b.ToText([0xff]));
    }
}
