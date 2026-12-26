require "base64"
require "compress/zlib"

# Streams of the arrays in `SampleArrays`, and of their rows 1 to 4, written by pyarrow 27.
module EveryTypeFixtures
  private def self.inflate(text : String) : Bytes
    Compress::Zlib::Reader.open(IO::Memory.new(Base64.decode(text)), &.getb_to_end)
  end

  # 9848 bytes, deflated
  EVERY_TYPE_STREAM = inflate(
    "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"
  )

  # 10008 bytes, deflated
  EVERY_TYPE_V4_STREAM = inflate(
    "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" \
    "NSr+34i//wfEAuqQ"
  )
end
