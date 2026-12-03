///|
#export_name("qw_input_bulk")
pub fn qw_input_bulk(bytes : FixedArray[Byte]) -> Unit {
  input_buf.val = bytes
}

///|
#export_name("qw_output_bulk")
pub fn qw_output_bulk() -> Bytes {
  output_buf.val
}

///|
#export_name("qw_pixel_bulk")
pub fn qw_pixel_bulk() -> FixedArray[Byte] {
  pixel_buf.val
}
