public class Main {

    public static void main(String[] args) throws Exception {

        if (args.length < 2) {
            System.out.println(
                    "Asi es como se debe usar: hadoop jar proyecto.jar Main <input> <output-base>"
            );
            System.exit(1);
        }

        String input = args[0];
        String outputBase = args[1];

        // WORD COUNT INDIVIDUAL
        System.out.println("Ejecutando WordCount de palabras...");

        int resultWords = WordCount.run(
                input,
                outputBase + "/words",
                "word"
        );

        if (resultWords != 0) {
            System.out.println("Error en WordCount de palabras");
            System.exit(1);
        }



        // WORD COUNT DE PARES
        System.out.println("Ejecutando WordCount de pares...");

        int resultPairs = WordCount.run(
                input,
                outputBase + "/pairs",
                "pair"
        );

        if (resultPairs != 0) {
            System.out.println("Error en WordCount de pares");
            System.exit(1);
        }


        System.out.println("WordCount terminado correctamente.");
    }
}




