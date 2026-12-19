import entities.Redis;

public class Main {

    public static void main(String[] args) {
        int defaultPort= 6379;
        for (int i =0 ;i< args.length; i++){
            if (args[i].equalsIgnoreCase("--port") || args[i].equalsIgnoreCase("-p")){
                defaultPort= Integer.parseInt(args[++i]);
                break;
            }
        }
        Redis redis = new Redis(defaultPort);
        System.out.println("Redis Server Listening on port: "+ defaultPort);
        redis.operation();
    }


}
