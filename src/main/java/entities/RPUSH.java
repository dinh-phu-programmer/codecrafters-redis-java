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

    public String lRange(String listKey, int start , int stop){
        StringBuilder builder= new StringBuilder();
        if (start >= stop || !data.containsKey(listKey)) return "*0\r\n";
        List<String> arrayVal = data.get(listKey);
        if (stop > arrayVal.size()) stop = arrayVal.size()-1;
        builder.append("*").append(stop - start + 1).append("\r\n");
        while (start <= stop) {
            String val = arrayVal.get(start);
            builder.append("$")
                    .append(val.length())
                    .append("\r\n")
                    .append(val)
                    .append("\r\n");
            start++;
        }
        return builder.toString();
    }
}
