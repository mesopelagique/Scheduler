#DECLARE($url : Text; $header : Text; $clientIP : Text; $serverIP : Text; $user : Text; $pw : Text)
If ($url="/scheduler@")
	var $r : Object:=cs:C1710.Monitor.new(Null:C1517; Null:C1517).handle($url)
	WEB SEND TEXT:C677($r.body; $r.contentType)
End if 