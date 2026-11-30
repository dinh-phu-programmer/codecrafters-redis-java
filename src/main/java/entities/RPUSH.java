package entities;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public record RPUSH(String id,Map<String, List<String>> data) {

    public void add(String listKey, List<String> vals){
        List<String> arrays = data.getOrDefault(listKey, new ArrayList<>());
        arrays.addAll(vals);
        data.put(listKey, arrays);
    }
}
