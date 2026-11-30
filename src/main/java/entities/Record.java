package entities;

import java.util.Map;

public record Record(String id, Map<String, String> data) {
    public Record{
        System.out.println("Data");
    }

    public String get(String key){
        if (data.containsKey(key)){
            String value = data.get(key);
            return "$"+value.length()+"\r\n"+value+"\r\n";
        }
        return "$-1\r\n";
    }

    public void set(String key, String value){
        this.data.putIfAbsent(key,value);
    }
}
